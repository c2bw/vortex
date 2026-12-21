//! Grouping, combined aggregates and sorting.
//!
//! Every value that is grouped, compared or added becomes a cell: a `u64` for numbers and
//! times, bytes for text, and 32 bytes for decimals. Cells of one column order as their values
//! do, so keys, extremes and sorting share them.

use crate::request::{caught, guarded};
use std::cmp::Ordering;
use std::sync::{Mutex, PoisonError};

use arrow_buffer::i256;
use futures::StreamExt;
use hashbrown::{HashMap, HashSet};
use rustler::{Atom, Encoder, Env, LocalPid, Resource, ResourceArc, Term};
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::{
    BoolArray, ChunkedArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex::array::buffer::BufferHandle;
use vortex::array::builders::builder_with_capacity_in;
use vortex::array::validity::Validity;
use vortex::array::{
    ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute,
    match_each_decimal_value_type, match_each_integer_ptype,
};
use vortex::buffer::{Buffer, BufferAllocatorRef, ByteBuffer};
use vortex::dtype::half::f16;
use vortex::dtype::{DType, DecimalDType, FieldNames, MAX_PRECISION, Nullability, PType};
use vortex::mask::Mask;
use vortex::scalar::{DecimalValue, PValue, Scalar, ScalarValue};

use crate::compact::compact;
use crate::local::read_error;
use crate::scan::Plan;
use crate::{Array, atoms, convert, request, stats};

const SIGN: u64 = 1 << 63;
const WIDE: usize = 32;

fn from_signed(value: i64) -> u64 {
    value as u64 ^ SIGN
}

fn to_signed(cell: u64) -> i64 {
    (cell ^ SIGN) as i64
}

/// Orders like the float, with one zero and one NaN, which comes last.
fn from_float(value: f64) -> u64 {
    let bits = if value.is_nan() {
        f64::NAN.to_bits() & !SIGN
    } else {
        // Adding zero turns -0.0 into 0.0.
        (value + 0.0).to_bits()
    };
    if bits & SIGN == 0 { bits | SIGN } else { !bits }
}

fn to_float(cell: u64) -> f64 {
    f64::from_bits(if cell & SIGN == 0 {
        !cell
    } else {
        cell & !SIGN
    })
}

fn from_decimal(value: i256) -> [u8; WIDE] {
    let mut bytes = value.to_be_bytes();
    bytes[0] ^= 0x80;
    bytes
}

fn to_decimal(mut bytes: [u8; WIDE]) -> i256 {
    bytes[0] ^= 0x80;
    i256::from_be_bytes(bytes)
}

enum Cells {
    Fixed(Vec<u64>),
    Wide(Vec<[u8; WIDE]>),
    Bytes(Strings),
}

struct Strings {
    array: VarBinViewArray,
    buffers: Vec<ByteBuffer>,
}

impl Strings {
    fn get(&self, row: usize) -> &[u8] {
        let view = &self.array.views()[row];
        if view.is_inlined() {
            view.as_inlined().value()
        } else {
            let view = view.as_view();
            &self.buffers[view.buffer_index as usize].as_slice()[view.as_range()]
        }
    }
}

struct Column {
    cells: Cells,
    valid: Mask,
}

impl Column {
    fn read(array: ArrayRef, ctx: &mut ExecutionCtx) -> Result<Self, Atom> {
        let valid = array
            .validity()
            .and_then(|validity| validity.execute_mask(array.len(), ctx))
            .map_err(read_error)?;
        Ok(Self {
            cells: cells(array, ctx)?,
            valid,
        })
    }
}

#[allow(clippy::unnecessary_cast)] // Each cast is needed for some widths only.
fn cells(array: ArrayRef, ctx: &mut ExecutionCtx) -> Result<Cells, Atom> {
    if !matches!(
        array.dtype(),
        DType::Bool(_)
            | DType::Primitive(..)
            | DType::Decimal(..)
            | DType::Utf8(_)
            | DType::Binary(_)
            | DType::Extension(_)
    ) {
        return Err(atoms::unsupported_type());
    }
    Ok(match array.execute::<Canonical>(ctx).map_err(read_error)? {
        Canonical::Bool(array) => {
            Cells::Fixed(array.to_bit_buffer().iter().map(u64::from).collect())
        }
        Canonical::Primitive(array) => Cells::Fixed(match array.ptype() {
            PType::F16 => floats(array.as_slice::<f16>(), |value| value.to_f64()),
            PType::F32 => floats(array.as_slice::<f32>(), f64::from),
            PType::F64 => floats(array.as_slice::<f64>(), |value| value),
            ptype if ptype.is_unsigned_int() => {
                match_each_integer_ptype!(ptype, |T| {
                    array
                        .as_slice::<T>()
                        .iter()
                        .map(|value| *value as u64)
                        .collect()
                })
            }
            ptype => match_each_integer_ptype!(ptype, |T| {
                array
                    .as_slice::<T>()
                    .iter()
                    .map(|value| from_signed(*value as i64))
                    .collect()
            }),
        }),
        Canonical::Decimal(array) => {
            Cells::Wide(match_each_decimal_value_type!(array.values_type(), |T| {
                array
                    .buffer::<T>()
                    .iter()
                    .map(|value| {
                        DecimalValue::from(*value)
                            .cast::<vortex::dtype::i256>()
                            .map(|value| from_decimal(value.into()))
                            .ok_or_else(atoms::internal)
                    })
                    .collect::<Result<_, _>>()?
            }))
        }
        Canonical::VarBinView(array) => Cells::Bytes(Strings {
            buffers: array
                .data_buffers()
                .iter()
                .map(BufferHandle::to_host_sync)
                .collect(),
            array,
        }),
        Canonical::Extension(array) if convert::is_uuid(array.ext_dtype()) => {
            let storage = array.storage_array().clone();
            let Canonical::FixedSizeList(storage) =
                storage.execute::<Canonical>(ctx).map_err(read_error)?
            else {
                return Err(atoms::internal());
            };
            let bytes = storage
                .elements()
                .clone()
                .execute::<PrimitiveArray>(ctx)
                .map_err(read_error)?;
            Cells::Wide(
                bytes
                    .as_slice::<u8>()
                    .chunks_exact(16)
                    .map(|uuid| {
                        let mut cell = [0; WIDE];
                        cell[..16].copy_from_slice(uuid);
                        cell
                    })
                    .collect(),
            )
        }
        Canonical::Extension(array) => return cells(array.storage_array().clone(), ctx),
        _ => return Err(atoms::unsupported_type()),
    })
}

fn floats<T: Copy>(values: &[T], widen: impl Fn(T) -> f64) -> Vec<u64> {
    values
        .iter()
        .map(|value| from_float(widen(*value)))
        .collect()
}

/// The fields of a batch, which is a struct without nulls of its own.
fn fields(batch: ArrayRef, ctx: &mut ExecutionCtx) -> Result<Vec<ArrayRef>, Atom> {
    match batch.execute::<Canonical>(ctx).map_err(read_error)? {
        Canonical::Struct(array) => Ok(array.iter_unmasked_fields().cloned().collect()),
        _ => Err(atoms::internal()),
    }
}

fn row_indices(rows: Vec<u64>) -> ArrayRef {
    PrimitiveArray::new(Buffer::from(rows), Validity::NonNullable).into_array()
}

/// Finds the group of a key.
enum Index {
    /// One group for all rows.
    Single,
    Fixed {
        groups: HashMap<u64, u32>,
        null: Option<u32>,
    },
    Bytes(HashMap<Box<[u8]>, u32>),
}

/// What an aggregate has seen so far, by group.
enum State {
    Count(Vec<u64>),
    Integers(Vec<i128>, Vec<u64>),
    Floats(Vec<f64>, Vec<u64>),
    Decimals(Vec<i256>, Vec<u64>),
    Fixed(Vec<Option<u64>>),
    Wide(Vec<Option<[u8; WIDE]>>),
    Bytes(Vec<Option<Box<[u8]>>>),
    Values(Vec<Option<Scalar>>),
    /// Distinct cells, each with its group in front, and their number by group.
    DistinctFixed(HashSet<(u32, u64)>, Vec<u64>),
    DistinctBytes(HashSet<Box<[u8]>>, Vec<u64>),
    /// Every number, which exact quantiles need.
    Samples(Vec<Vec<f64>>),
    Moments(Vec<Moments>),
}

/// Count, mean and sum of squared distances from the mean, by Welford's method.
#[derive(Clone, Copy, Default)]
struct Moments {
    count: u64,
    mean: f64,
    squares: f64,
}

impl Moments {
    fn add(&mut self, value: f64) {
        self.count += 1;
        let distance = value - self.mean;
        self.mean += distance / self.count as f64;
        self.squares += distance * (value - self.mean);
    }

    fn merge(&mut self, other: Self) {
        let count = self.count + other.count;
        if other.count == 0 {
            return;
        }
        let distance = other.mean - self.mean;
        let share = other.count as f64 / count as f64;
        self.squares += other.squares + distance * distance * self.count as f64 * share;
        self.mean += distance * share;
        self.count = count;
    }

    /// The variance of a sample, which needs two values.
    fn variance(self) -> Option<f64> {
        (self.count > 1).then(|| self.squares / (self.count - 1) as f64)
    }
}

/// The value below which a share of the samples lies, between the two nearest ones.
fn quantile(samples: &mut [f64], share: f64) -> Option<f64> {
    let last = samples.len().checked_sub(1)?;
    let position = share * last as f64;
    let below = (position.floor() as usize).min(last);
    let (_, low, above) = samples.select_nth_unstable_by(below, f64::total_cmp);
    let low = *low;
    let part = position - below as f64;
    if part == 0.0 {
        return Some(low);
    }
    let high = above.iter().copied().min_by(f64::total_cmp).unwrap_or(low);
    Some(if low == high {
        low
    } else {
        low + (high - low) * part
    })
}

/// The numbers of a column as floats.
fn number(cells: &Cells, row: usize, dtype: &DType) -> f64 {
    match cells {
        Cells::Fixed(cells) if dtype.is_float() => to_float(cells[row]),
        Cells::Fixed(cells) if dtype.is_signed_int() => to_signed(cells[row]) as f64,
        Cells::Fixed(cells) => cells[row] as f64,
        Cells::Wide(cells) => {
            let scale = match dtype {
                DType::Decimal(decimal, _) => i32::from(decimal.scale()),
                _ => 0,
            };
            decimal_to_float(to_decimal(cells[row]), scale)
        }
        Cells::Bytes(_) => f64::NAN,
    }
}

fn decimal_to_float(value: i256, scale: i32) -> f64 {
    let digits = match value.to_i128() {
        Some(value) => value as f64,
        None => value.to_string().parse().unwrap_or(f64::NAN),
    };
    digits / 10f64.powi(scale)
}

impl State {
    fn new(operation: Atom, dtype: Option<&DType>) -> Result<Self, Atom> {
        let unsupported = Err(atoms::unsupported_operation());
        if operation == atoms::count() || operation == atoms::null_count() {
            return Ok(Self::Count(Vec::new()));
        }
        let Some(dtype) = dtype else {
            return unsupported;
        };
        if operation == atoms::first() || operation == atoms::last() {
            return Ok(Self::Values(Vec::new()));
        }
        let numeric = matches!(
            dtype,
            DType::Primitive(..) | DType::Decimal(..) | DType::Bool(_)
        );
        if operation == atoms::quantile() && numeric {
            return Ok(Self::Samples(Vec::new()));
        }
        if (operation == atoms::variance() || operation == atoms::stddev()) && numeric {
            return Ok(Self::Moments(Vec::new()));
        }
        if operation == atoms::count_distinct() {
            return match dtype {
                DType::Bool(_) | DType::Primitive(..) => {
                    Ok(Self::DistinctFixed(HashSet::new(), Vec::new()))
                }
                DType::Extension(ext) if matches!(ext.storage_dtype(), DType::Primitive(..)) => {
                    Ok(Self::DistinctFixed(HashSet::new(), Vec::new()))
                }
                DType::Decimal(..) | DType::Utf8(_) | DType::Binary(_) => {
                    Ok(Self::DistinctBytes(HashSet::new(), Vec::new()))
                }
                DType::Extension(ext) if convert::is_uuid(ext) => {
                    Ok(Self::DistinctBytes(HashSet::new(), Vec::new()))
                }
                _ => unsupported,
            };
        }
        let adds = operation == atoms::sum() || operation == atoms::mean();
        if !adds && operation != atoms::min() && operation != atoms::max() {
            return unsupported;
        }
        match dtype {
            DType::Primitive(ptype, _) if adds && ptype.is_float() => {
                Ok(Self::Floats(Vec::new(), Vec::new()))
            }
            DType::Primitive(..) | DType::Bool(_) if adds => {
                Ok(Self::Integers(Vec::new(), Vec::new()))
            }
            DType::Decimal(..) if adds => Ok(Self::Decimals(Vec::new(), Vec::new())),
            _ if adds => unsupported,
            DType::Decimal(..) => Ok(Self::Wide(Vec::new())),
            DType::Extension(ext) if convert::is_uuid(ext) => Ok(Self::Wide(Vec::new())),
            DType::Utf8(_) | DType::Binary(_) => Ok(Self::Bytes(Vec::new())),
            DType::Bool(_) | DType::Primitive(..) => Ok(Self::Fixed(Vec::new())),
            DType::Extension(ext) if matches!(ext.storage_dtype(), DType::Primitive(..)) => {
                Ok(Self::Fixed(Vec::new()))
            }
            _ => unsupported,
        }
    }

    fn resize(&mut self, groups: usize) {
        match self {
            Self::Count(counts) => counts.resize(groups, 0),
            Self::Integers(sums, counts) => {
                sums.resize(groups, 0);
                counts.resize(groups, 0);
            }
            Self::Floats(sums, counts) => {
                sums.resize(groups, 0.0);
                counts.resize(groups, 0);
            }
            Self::Decimals(sums, counts) => {
                sums.resize(groups, i256::ZERO);
                counts.resize(groups, 0);
            }
            Self::Fixed(best) => best.resize(groups, None),
            Self::Wide(best) => best.resize(groups, None),
            Self::Bytes(best) => best.resize(groups, None),
            Self::Values(values) => values.resize(groups, None),
            Self::DistinctFixed(_, counts) | Self::DistinctBytes(_, counts) => {
                counts.resize(groups, 0);
            }
            Self::Samples(samples) => samples.resize(groups, Vec::new()),
            Self::Moments(moments) => moments.resize(groups, Moments::default()),
        }
    }
}

struct Aggregate {
    operation: Atom,
    /// The column of a batch that it reads, and its dtype. A row count reads none.
    input: Option<(usize, DType)>,
    /// The condition column that chooses its rows.
    filter: Option<usize>,
    /// The share of values below a quantile.
    share: f64,
    state: State,
}

/// Why a grouping cannot run, with the number of the key or aggregate behind it.
enum Refusal {
    Code(Atom),
    Key(Atom, usize),
    Aggregate(Atom, usize),
}

impl From<Atom> for Refusal {
    fn from(code: Atom) -> Self {
        Self::Code(code)
    }
}

impl Refusal {
    fn code(self) -> Atom {
        match self {
            Self::Code(code) | Self::Key(code, _) | Self::Aggregate(code, _) => code,
        }
    }
}

impl Encoder for Refusal {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        match self {
            Self::Code(code) => code.encode(env),
            Self::Key(code, index) => (
                code,
                std::collections::HashMap::from([(atoms::key(), *index)]),
            )
                .encode(env),
            Self::Aggregate(code, index) => (
                code,
                std::collections::HashMap::from([(atoms::aggregate(), *index)]),
            )
                .encode(env),
        }
    }
}

/// The operation, its input column, its condition column and a quantile's share.
type Spec = (Atom, Option<usize>, Option<usize>, Option<f64>);

fn better(maximum: bool, order: Ordering) -> bool {
    order
        == if maximum {
            Ordering::Greater
        } else {
            Ordering::Less
        }
}

fn each_valid(valid: &Mask, groups: &[u32], mut visit: impl FnMut(usize, usize)) {
    if valid.all_true() {
        for (row, group) in groups.iter().enumerate() {
            visit(row, *group as usize);
        }
    } else {
        for (row, group) in groups.iter().enumerate() {
            if valid.value(row) {
                visit(row, *group as usize);
            }
        }
    }
}

impl Aggregate {
    /// Adds a batch whose rows belong to `groups`. Returns the bytes it newly holds.
    fn update(
        &mut self,
        columns: &[Option<Column>],
        arrays: &[ArrayRef],
        masks: &[Option<Mask>],
        groups: &[u32],
        ctx: &mut ExecutionCtx,
    ) -> Result<u64, Atom> {
        let chosen = match self.filter {
            Some(filter) => masks[filter].clone().ok_or_else(atoms::internal)?,
            None => Mask::new_true(groups.len()),
        };
        let Some((input, dtype)) = &self.input else {
            if let State::Count(counts) = &mut self.state {
                each_valid(&chosen, groups, |_, group| counts[group] += 1);
            }
            return Ok(0);
        };
        let mut held = 0;
        if let State::Values(values) = &mut self.state {
            let last = self.operation == atoms::last();
            return pick(values, &arrays[*input], &chosen, groups, last, ctx);
        }
        let maximum = self.operation == atoms::max();
        if let State::Count(counts) = &mut self.state {
            let valid = arrays[*input]
                .validity()
                .and_then(|validity| validity.execute_mask(groups.len(), ctx))
                .map_err(read_error)?;
            let wanted = self.operation == atoms::count();
            each_valid(&chosen, groups, |row, group| {
                counts[group] += u64::from(valid.value(row) == wanted);
            });
            return Ok(0);
        }
        let column = columns[*input].as_ref().ok_or_else(atoms::internal)?;
        let valid = &(&column.valid & &chosen);
        let nan = from_float(f64::NAN);
        let float = dtype.is_float();
        match (&mut self.state, &column.cells) {
            (State::Integers(sums, counts), Cells::Fixed(cells)) => {
                let signed = dtype.is_signed_int();
                each_valid(valid, groups, |row, group| {
                    sums[group] += if signed {
                        i128::from(to_signed(cells[row]))
                    } else {
                        i128::from(cells[row])
                    };
                    counts[group] += 1;
                });
            }
            (State::Floats(sums, counts), Cells::Fixed(cells)) => {
                each_valid(valid, groups, |row, group| {
                    if cells[row] != nan {
                        sums[group] += to_float(cells[row]);
                        counts[group] += 1;
                    }
                });
            }
            (State::Decimals(sums, counts), Cells::Wide(cells)) => {
                let mut overflow = false;
                each_valid(valid, groups, |row, group| {
                    match sums[group].checked_add(to_decimal(cells[row])) {
                        Some(sum) => sums[group] = sum,
                        None => overflow = true,
                    }
                    counts[group] += 1;
                });
                if overflow {
                    return Err(atoms::overflow());
                }
            }
            (State::Fixed(best), Cells::Fixed(cells)) => {
                each_valid(valid, groups, |row, group| {
                    let cell = cells[row];
                    if (!float || cell != nan)
                        && best[group].is_none_or(|known| better(maximum, cell.cmp(&known)))
                    {
                        best[group] = Some(cell);
                    }
                });
            }
            (State::Wide(best), Cells::Wide(cells)) => {
                each_valid(valid, groups, |row, group| {
                    if best[group].is_none_or(|known| better(maximum, cells[row].cmp(&known))) {
                        best[group] = Some(cells[row]);
                    }
                });
            }
            (State::Bytes(best), Cells::Bytes(cells)) => {
                each_valid(valid, groups, |row, group| {
                    let cell = cells.get(row);
                    if best[group]
                        .as_deref()
                        .is_none_or(|known| better(maximum, cell.cmp(known)))
                    {
                        held += cell.len() as u64;
                        best[group] = Some(cell.into());
                    }
                });
            }
            (State::DistinctFixed(seen, counts), Cells::Fixed(cells)) => {
                each_valid(valid, groups, |row, group| {
                    if seen.insert((group as u32, cells[row])) {
                        counts[group] += 1;
                        held += 24;
                    }
                });
            }
            (State::DistinctBytes(seen, counts), cells) => {
                let mut key = Vec::new();
                each_valid(valid, groups, |row, group| {
                    key.clear();
                    key.extend_from_slice(&(group as u32).to_le_bytes());
                    match cells {
                        Cells::Fixed(cells) => key.extend_from_slice(&cells[row].to_le_bytes()),
                        Cells::Wide(cells) => key.extend_from_slice(&cells[row]),
                        Cells::Bytes(cells) => key.extend_from_slice(cells.get(row)),
                    }
                    if !seen.contains(key.as_slice()) {
                        seen.insert(key.as_slice().into());
                        counts[group] += 1;
                        held += key.len() as u64 + 24;
                    }
                });
            }
            (State::Samples(samples), cells) => {
                each_valid(valid, groups, |row, group| {
                    let value = number(cells, row, dtype);
                    if !value.is_nan() {
                        samples[group].push(value);
                        held += 8;
                    }
                });
            }
            (State::Moments(moments), cells) => {
                each_valid(valid, groups, |row, group| {
                    let value = number(cells, row, dtype);
                    if !value.is_nan() {
                        moments[group].add(value);
                    }
                });
            }
            _ => return Err(atoms::internal()),
        }
        Ok(held)
    }

    /// Adds the state of a later part, whose groups are numbered by `groups` here.
    fn merge(&mut self, other: Self, groups: &[u32]) -> Result<(), Atom> {
        let maximum = self.operation == atoms::max();
        let last = self.operation == atoms::last();
        let pairs = groups.iter().map(|group| *group as usize);
        match (&mut self.state, other.state) {
            (State::Count(into), State::Count(from)) => {
                pairs
                    .zip(from)
                    .for_each(|(group, count)| into[group] += count);
            }
            (State::Integers(sums, counts), State::Integers(more, seen)) => {
                for ((group, sum), count) in pairs.zip(more).zip(seen) {
                    sums[group] += sum;
                    counts[group] += count;
                }
            }
            (State::Floats(sums, counts), State::Floats(more, seen)) => {
                for ((group, sum), count) in pairs.zip(more).zip(seen) {
                    sums[group] += sum;
                    counts[group] += count;
                }
            }
            (State::Decimals(sums, counts), State::Decimals(more, seen)) => {
                for ((group, sum), count) in pairs.zip(more).zip(seen) {
                    sums[group] = sums[group].checked_add(sum).ok_or_else(atoms::overflow)?;
                    counts[group] += count;
                }
            }
            (State::Fixed(best), State::Fixed(more)) => keep_best(best, pairs.zip(more), maximum),
            (State::Wide(best), State::Wide(more)) => keep_best(best, pairs.zip(more), maximum),
            (State::Bytes(best), State::Bytes(more)) => keep_best(best, pairs.zip(more), maximum),
            (State::Values(values), State::Values(more)) => {
                for (group, value) in pairs.zip(more) {
                    if value.is_some() && (last || values[group].is_none()) {
                        values[group] = value;
                    }
                }
            }
            (State::DistinctFixed(seen, counts), State::DistinctFixed(more, _)) => {
                for (group, cell) in more {
                    let group = groups[group as usize];
                    if seen.insert((group, cell)) {
                        counts[group as usize] += 1;
                    }
                }
            }
            (State::DistinctBytes(seen, counts), State::DistinctBytes(more, _)) => {
                for mut key in more {
                    let (number, _) = key
                        .split_first_chunk_mut::<4>()
                        .ok_or_else(atoms::internal)?;
                    let group = groups[u32::from_le_bytes(*number) as usize];
                    *number = group.to_le_bytes();
                    if seen.insert(key) {
                        counts[group as usize] += 1;
                    }
                }
            }
            (State::Samples(samples), State::Samples(more)) => {
                for (group, more) in pairs.zip(more) {
                    samples[group].extend(more);
                }
            }
            (State::Moments(moments), State::Moments(more)) => {
                for (group, more) in pairs.zip(more) {
                    moments[group].merge(more);
                }
            }
            _ => return Err(atoms::internal()),
        }
        Ok(())
    }

    fn finish(self) -> Result<ArrayRef, Atom> {
        let nullable = Nullability::Nullable;
        let mean = self.operation == atoms::mean();
        let deviation = self.operation == atoms::stddev();
        let share = self.share;
        let float = DType::Primitive(PType::F64, nullable);
        let average = |sum: f64, count: u64| Scalar::primitive(sum / count as f64, nullable);
        let dtype = self.input.map(|(_, dtype)| dtype);
        let known = || dtype.clone().ok_or_else(atoms::internal);
        match self.state {
            State::Count(counts)
            | State::DistinctFixed(_, counts)
            | State::DistinctBytes(_, counts) => {
                Ok(PrimitiveArray::new(Buffer::from(counts), Validity::NonNullable).into_array())
            }
            State::Integers(sums, counts) => {
                let signed = known()?.is_signed_int();
                let ptype = if signed { PType::I64 } else { PType::U64 };
                let dtype = if mean {
                    float
                } else {
                    DType::Primitive(ptype, nullable)
                };
                build(&dtype, sums.into_iter().zip(counts), |(sum, count)| {
                    Ok(if count == 0 {
                        None
                    } else if mean {
                        Some(average(sum as f64, count))
                    } else if signed {
                        let sum = i64::try_from(sum).map_err(|_| atoms::overflow())?;
                        Some(Scalar::primitive(sum, nullable))
                    } else {
                        let sum = u64::try_from(sum).map_err(|_| atoms::overflow())?;
                        Some(Scalar::primitive(sum, nullable))
                    })
                })
            }
            State::Floats(sums, counts) => {
                build(&float, sums.into_iter().zip(counts), |(sum, count)| {
                    Ok((count > 0).then(|| {
                        if mean {
                            average(sum, count)
                        } else {
                            Scalar::primitive(sum, nullable)
                        }
                    }))
                })
            }
            State::Samples(samples) => build(&float, samples.into_iter(), |mut samples| {
                Ok(quantile(&mut samples, share).map(|value| Scalar::primitive(value, nullable)))
            }),
            State::Moments(moments) => build(&float, moments.into_iter(), |moments| {
                Ok(moments.variance().map(|value| {
                    Scalar::primitive(if deviation { value.sqrt() } else { value }, nullable)
                }))
            }),
            State::Decimals(sums, counts) => {
                let DType::Decimal(source, _) = known()? else {
                    return Err(atoms::internal());
                };
                let precision = source.precision().saturating_add(10).min(MAX_PRECISION);
                let target = DecimalDType::try_new(precision, source.scale())
                    .map_err(|_| atoms::internal())?;
                let target = DType::Decimal(target, nullable);
                let dtype = if mean { &float } else { &target };
                build(dtype, sums.into_iter().zip(counts), |(sum, count)| {
                    if count == 0 {
                        return Ok(None);
                    }
                    if mean {
                        let sum = decimal_to_float(sum, i32::from(source.scale()));
                        return Ok(Some(average(sum, count)));
                    }
                    Scalar::try_new(
                        target.clone(),
                        Some(ScalarValue::Decimal(DecimalValue::I256(sum.into()))),
                    )
                    .map(Some)
                    .map_err(|_| atoms::overflow())
                })
            }
            State::Fixed(best) => {
                let dtype = known()?.as_nullable();
                let storage = match &dtype {
                    DType::Extension(ext) => ext.storage_dtype().clone(),
                    other => other.clone(),
                };
                build(&dtype, best.into_iter(), |cell| {
                    cell.map(|cell| extreme(&dtype, &storage, cell)).transpose()
                })
            }
            State::Wide(best) => {
                let dtype = known()?.as_nullable();
                build(&dtype, best.into_iter(), |cell| {
                    cell.map(|cell| {
                        let value = if dtype.is_decimal() {
                            ScalarValue::Decimal(DecimalValue::I256(to_decimal(cell).into()))
                        } else {
                            ScalarValue::Tuple(
                                cell[..16]
                                    .iter()
                                    .map(|byte| Some(ScalarValue::Primitive(PValue::U8(*byte))))
                                    .collect(),
                            )
                        };
                        Scalar::try_new(dtype.clone(), Some(value)).map_err(|_| atoms::internal())
                    })
                    .transpose()
                })
            }
            State::Bytes(best) => {
                let dtype = known()?.as_nullable();
                let text = matches!(dtype, DType::Utf8(_));
                build(&dtype, best.into_iter(), |cell| {
                    cell.map(|cell| {
                        if text {
                            std::str::from_utf8(&cell)
                                .map(|text| Scalar::utf8(text, nullable))
                                .map_err(|_| atoms::invalid_format())
                        } else {
                            Ok(Scalar::binary(ByteBuffer::copy_from(&cell), nullable))
                        }
                    })
                    .transpose()
                })
            }
            State::Values(values) => {
                let dtype = known()?.as_nullable();
                build(&dtype, values.into_iter(), |value| {
                    value
                        .map(|value| {
                            Scalar::try_new(dtype.clone(), value.value().cloned())
                                .map_err(|_| atoms::internal())
                        })
                        .transpose()
                })
            }
        }
    }
}

fn keep_best<T: Ord>(
    best: &mut [Option<T>],
    more: impl Iterator<Item = (usize, Option<T>)>,
    maximum: bool,
) {
    for (group, value) in more {
        if let Some(value) = value
            && best[group]
                .as_ref()
                .is_none_or(|known| better(maximum, value.cmp(known)))
        {
            best[group] = Some(value);
        }
    }
}

/// Keeps the first or last value of each group that is not null.
fn pick(
    values: &mut [Option<Scalar>],
    array: &ArrayRef,
    chosen: &Mask,
    groups: &[u32],
    last: bool,
    ctx: &mut ExecutionCtx,
) -> Result<u64, Atom> {
    let valid = array
        .validity()
        .and_then(|validity| validity.execute_mask(array.len(), ctx))
        .map_err(read_error)?;
    let mut rows: HashMap<u32, usize> = HashMap::new();
    each_valid(&(&valid & chosen), groups, |row, group| {
        if last {
            rows.insert(group as u32, row);
        } else if values[group].is_none() {
            rows.entry(group as u32).or_insert(row);
        }
    });
    let mut held = 0;
    let mut probe = array.repeated_probe();
    for (group, row) in rows {
        let value = probe.execute_scalar(row, ctx).map_err(read_error)?;
        held += value.approx_nbytes() as u64;
        values[group as usize] = Some(value);
    }
    Ok(held)
}

/// Rebuilds the number or time behind a cell.
fn extreme(dtype: &DType, storage: &DType, cell: u64) -> Result<Scalar, Atom> {
    let value = match storage {
        DType::Bool(_) => ScalarValue::Bool(cell != 0),
        DType::Primitive(ptype, _) => ScalarValue::Primitive(match ptype {
            PType::U8 => PValue::U8(cell as u8),
            PType::U16 => PValue::U16(cell as u16),
            PType::U32 => PValue::U32(cell as u32),
            PType::U64 => PValue::U64(cell),
            PType::I8 => PValue::I8(to_signed(cell) as i8),
            PType::I16 => PValue::I16(to_signed(cell) as i16),
            PType::I32 => PValue::I32(to_signed(cell) as i32),
            PType::I64 => PValue::I64(to_signed(cell)),
            PType::F16 => PValue::F16(f16::from_f64(to_float(cell))),
            PType::F32 => PValue::F32(to_float(cell) as f32),
            PType::F64 => PValue::F64(to_float(cell)),
        }),
        _ => return Err(atoms::internal()),
    };
    Scalar::try_new(dtype.clone(), Some(value)).map_err(|_| atoms::internal())
}

fn build<T>(
    dtype: &DType,
    values: impl ExactSizeIterator<Item = T>,
    scalar: impl Fn(T) -> Result<Option<Scalar>, Atom>,
) -> Result<ArrayRef, Atom> {
    let mut builder = builder_with_capacity_in(
        dtype,
        values.len(),
        &BufferAllocatorRef::statically_allocated(),
    );
    for value in values {
        match scalar(value)? {
            Some(value) => builder
                .append_scalar(&value)
                .map_err(|_| atoms::internal())?,
            None => builder.append_null(),
        }
    }
    Ok(builder.finish())
}

/// The groups of one part of the data, in the order in which their keys first appear.
struct Groups {
    index: Index,
    len: usize,
    keys: usize,
    /// The key columns of new groups, one entry per batch that had some.
    key_rows: Vec<Vec<ArrayRef>>,
    key_dtypes: Vec<DType>,
    aggregates: Vec<Aggregate>,
    /// Estimated bytes held, and the limits on groups and bytes.
    held: u64,
    /// The share of `held` that the aggregates hold.
    values: u64,
    limits: (u64, u64),
}

impl Groups {
    fn new(
        dtype: &DType,
        keys: usize,
        aggregates: Vec<Spec>,
        limits: (u64, u64),
    ) -> Result<Self, Refusal> {
        let dtypes: Vec<DType> = dtype
            .as_struct_fields_opt()
            .ok_or_else(atoms::internal)?
            .fields()
            .collect();
        let key_dtypes = dtypes.get(..keys).ok_or_else(atoms::internal)?.to_vec();
        for (index, key) in key_dtypes.iter().enumerate() {
            let storage = match key {
                DType::Extension(ext) if !convert::is_uuid(ext) => ext.storage_dtype(),
                other => other,
            };
            if storage.is_struct()
                || matches!(
                    storage,
                    DType::List(..) | DType::FixedSizeList(..) | DType::Null
                )
            {
                return Err(Refusal::Key(atoms::unsupported_type(), index));
            }
        }
        let aggregates = aggregates
            .into_iter()
            .enumerate()
            .map(|(index, (operation, input, filter, share))| {
                let input = input
                    .map(|input| {
                        Ok::<_, Atom>((
                            input,
                            dtypes.get(input).ok_or_else(atoms::internal)?.clone(),
                        ))
                    })
                    .transpose()?;
                if filter.is_some_and(|filter| !matches!(dtypes.get(filter), Some(DType::Bool(_))))
                {
                    return Err(Refusal::Aggregate(atoms::type_mismatch(), index));
                }
                let state = State::new(operation, input.as_ref().map(|(_, dtype)| dtype))
                    .map_err(|code| Refusal::Aggregate(code, index))?;
                Ok(Aggregate {
                    operation,
                    input,
                    filter,
                    share: share.unwrap_or(0.5),
                    state,
                })
            })
            .collect::<Result<Vec<_>, Refusal>>()?;
        let index = match key_dtypes.as_slice() {
            [] => Index::Single,
            [DType::Bool(_) | DType::Primitive(..)] => Index::Fixed {
                groups: HashMap::new(),
                null: None,
            },
            [DType::Extension(ext)] if matches!(ext.storage_dtype(), DType::Primitive(..)) => {
                Index::Fixed {
                    groups: HashMap::new(),
                    null: None,
                }
            }
            _ => Index::Bytes(HashMap::new()),
        };
        let mut groups = Self {
            // Without keys there is one group, even for no rows.
            len: usize::from(keys == 0),
            index,
            keys,
            key_rows: Vec::new(),
            key_dtypes,
            aggregates,
            held: 0,
            values: 0,
            limits,
        };
        groups.resize();
        Ok(groups)
    }

    fn resize(&mut self) {
        for aggregate in &mut self.aggregates {
            aggregate.state.resize(self.len);
        }
    }

    /// Numbers the groups of a batch, adding the new ones.
    fn assign(
        &mut self,
        keys: &[ArrayRef],
        rows: usize,
        ctx: &mut ExecutionCtx,
    ) -> Result<Vec<u32>, Atom> {
        let known = self.len;
        let mut firsts = Vec::new();
        let mut len = self.len;
        let mut held = 0;
        let mut add = |row: usize, bytes: usize| {
            firsts.push(row as u64);
            held += bytes as u64;
            len += 1;
            (len - 1) as u32
        };
        let mut numbers = Vec::with_capacity(rows);
        match &mut self.index {
            Index::Single => numbers.resize(rows, 0),
            Index::Fixed { groups, null } => {
                let column = Column::read(keys[0].clone(), ctx)?;
                let Cells::Fixed(cells) = &column.cells else {
                    return Err(atoms::internal());
                };
                let all = column.valid.all_true();
                for (row, cell) in cells.iter().enumerate() {
                    numbers.push(if all || column.valid.value(row) {
                        *groups.entry(*cell).or_insert_with(|| add(row, 24))
                    } else {
                        *null.get_or_insert_with(|| add(row, 0))
                    });
                }
            }
            Index::Bytes(groups) => {
                let columns = keys
                    .iter()
                    .map(|key| Column::read(key.clone(), ctx))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut key = Vec::new();
                for row in 0..rows {
                    key.clear();
                    for column in &columns {
                        if !column.valid.value(row) {
                            key.push(0);
                            continue;
                        }
                        key.push(1);
                        match &column.cells {
                            Cells::Fixed(cells) => key.extend_from_slice(&cells[row].to_le_bytes()),
                            Cells::Wide(cells) => key.extend_from_slice(&cells[row]),
                            Cells::Bytes(cells) => {
                                let bytes = cells.get(row);
                                key.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                                key.extend_from_slice(bytes);
                            }
                        }
                    }
                    numbers.push(match groups.get(key.as_slice()) {
                        Some(group) => *group,
                        None => {
                            // The key is held twice: here and in the result.
                            let group = add(row, 48 + 2 * key.len());
                            groups.insert(key.as_slice().into(), group);
                            group
                        }
                    });
                }
            }
        }
        if len > known {
            let states = self.aggregates.len() as u64 * 24;
            self.held += held + states * (len - known) as u64;
            self.len = len;
            self.check()?;
            self.resize();
            let rows = row_indices(firsts);
            let keys = keys
                .iter()
                .map(|key| compact(key.take(rows.clone())?, ctx))
                .collect::<Result<Vec<_>, _>>()
                .map_err(read_error)?;
            self.key_rows.push(keys);
        }
        Ok(numbers)
    }

    fn check(&self) -> Result<(), Atom> {
        let (max_rows, max_bytes) = self.limits;
        if self.len as u64 > max_rows.min(u64::from(u32::MAX)) || self.held > max_bytes {
            return Err(atoms::resource_limit());
        }
        Ok(())
    }

    fn update(&mut self, batch: ArrayRef, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        let rows = batch.len();
        if rows == 0 {
            return Ok(());
        }
        let arrays = fields(batch, ctx)?;
        let numbers = self.assign(&arrays[..self.keys], rows, ctx)?;
        // Columns that several aggregates read are decoded once.
        let mut columns: Vec<Option<Column>> = arrays.iter().map(|_| None).collect();
        for aggregate in &self.aggregates {
            if let Some((input, _)) = aggregate.input
                && !matches!(aggregate.state, State::Count(_) | State::Values(_))
                && columns[input].is_none()
            {
                columns[input] = Some(Column::read(arrays[input].clone(), ctx)?);
            }
        }
        let mut masks: Vec<Option<Mask>> = arrays.iter().map(|_| None).collect();
        for filter in self.aggregates.iter().filter_map(|a| a.filter) {
            if masks[filter].is_none() {
                let bits = arrays[filter].clone().execute::<BoolArray>(ctx);
                let mask = bits.and_then(|bits| bits.to_mask_fill_null_false(ctx));
                masks[filter] = Some(mask.map_err(read_error)?);
            }
        }
        for aggregate in &mut self.aggregates {
            let held = aggregate.update(&columns, &arrays, &masks, &numbers, ctx)?;
            self.held += held;
            self.values += held;
        }
        self.check()
    }

    /// Adds the groups of a later part of the data.
    fn merge(&mut self, mut other: Self, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        let mut numbers = Vec::with_capacity(other.len);
        if self.keys == 0 {
            numbers.push(0);
        }
        for keys in std::mem::take(&mut other.key_rows) {
            numbers.extend(self.assign(&keys, keys[0].len(), ctx)?);
        }
        for (aggregate, more) in self.aggregates.iter_mut().zip(other.aggregates) {
            aggregate.merge(more, &numbers)?;
        }
        // An upper bound: distinct values that both parts have are counted twice.
        self.held += other.values;
        self.values += other.values;
        self.check()
    }

    fn finish(self, names: Vec<String>, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
        let len = self.len;
        let mut columns = Vec::with_capacity(names.len());
        for (key, dtype) in self.key_dtypes.into_iter().enumerate() {
            let parts: Vec<_> = self.key_rows.iter().map(|keys| keys[key].clone()).collect();
            let column = ChunkedArray::try_new(parts, dtype).map_err(read_error)?;
            columns.push(compact(column.into_array(), ctx).map_err(read_error)?);
        }
        for aggregate in self.aggregates {
            columns.push(aggregate.finish()?);
        }
        let names = FieldNames::from_iter(names.iter().map(String::as_str));
        StructArray::try_new(names, columns, len, Validity::NonNullable)
            .map(IntoArray::into_array)
            .map_err(read_error)
    }
}

/// The groups of one file, until they are merged with those of the others.
struct Partial(Mutex<Option<Groups>>, #[allow(dead_code)] stats::Tracked);

#[rustler::resource_impl]
impl Resource for Partial {}

impl Partial {
    fn new(groups: Groups) -> ResourceArc<Self> {
        let tracked = stats::Tracked::array(groups.held);
        ResourceArc::new(Self(Mutex::new(Some(groups)), tracked))
    }

    fn take(&self) -> Result<Groups, Atom> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(atoms::closed)
    }
}

/// Aggregates the rows of a plan whose projection holds `keys` key columns, then the inputs.
#[rustler::nif]
fn scan_group(
    env: Env,
    plan: ResourceArc<Plan>,
    keys: usize,
    aggregates: Vec<Spec>,
    limits: (u64, u64),
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Refusal> {
    let lease = plan.lease()?;
    let mut groups = Groups::new(plan.dtype(), keys, aggregates, limits)?;
    request::submit(env, owner, timeout, async move {
        let mut ctx = lease.session().create_execution_ctx();
        let mut stream = plan.stream(&lease, false, None)?;
        while let Some(batch) = stream.next().await {
            groups.update(batch.map_err(read_error)?, &mut ctx)?;
        }
        Ok(Partial::new(groups))
    })
    .map_err(Refusal::from)
}

/// Aggregates a table shaped like the projection of `scan_group`.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_group(
    env: Env<'_>,
    array: ResourceArc<Array>,
    keys: usize,
    aggregates: Vec<Spec>,
    limits: (u64, u64),
) -> Term<'_> {
    guarded(env, || group(&array.0, keys, aggregates, limits))
}

fn group(
    array: &ArrayRef,
    keys: usize,
    aggregates: Vec<Spec>,
    limits: (u64, u64),
) -> Result<ResourceArc<Partial>, Refusal> {
    let session = &request::executor()?.session;
    let mut groups = Groups::new(array.dtype(), keys, aggregates, limits)?;
    groups.update(array.clone(), &mut session.create_execution_ctx())?;
    Ok(Partial::new(groups))
}

/// Builds the table of groups.
#[rustler::nif(schedule = "DirtyCpu")]
fn groups_finish(env: Env<'_>, part: ResourceArc<Partial>, names: Vec<String>) -> Term<'_> {
    guarded(env, || finish(&part, names))
}

fn finish(part: &Partial, names: Vec<String>) -> Result<ResourceArc<Array>, Atom> {
    let session = &request::executor()?.session;
    let array = part
        .take()?
        .finish(names, &mut session.create_execution_ctx())?;
    Ok(ResourceArc::new(Array::new(array)))
}

/// Adds the groups of a later part of the data to `into`. The later part is used up.
#[rustler::nif(schedule = "DirtyCpu")]
fn groups_merge(into: ResourceArc<Partial>, part: ResourceArc<Partial>) -> Result<Atom, Atom> {
    caught(|| {
        let session = &request::executor()?.session;
        let later = part.take()?;
        into.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
            .ok_or_else(atoms::closed)?
            .merge(later, &mut session.create_execution_ctx())?;
        Ok(atoms::ok())
    })
}

/// Splits `rows` by the columns of `keys`. Returns the distinct keys and the rows of each, in
/// the order in which the keys first appear.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_split(
    env: Env<'_>,
    keys: ResourceArc<Array>,
    rows: ResourceArc<Array>,
    max_groups: u64,
) -> Term<'_> {
    guarded(env, || split(&keys.0, &rows.0, max_groups))
}

type Split = (ResourceArc<Array>, Vec<ResourceArc<Array>>);

fn split(keys: &ArrayRef, rows: &ArrayRef, max_groups: u64) -> Result<Split, Atom> {
    if keys.len() != rows.len() {
        return Err(atoms::internal());
    }
    let session = &request::executor()?.session;
    let mut ctx = session.create_execution_ctx();
    let names: Vec<String> = keys
        .dtype()
        .as_struct_fields_opt()
        .ok_or_else(atoms::internal)?
        .names()
        .iter()
        .map(ToString::to_string)
        .collect();
    let mut groups = Groups::new(
        keys.dtype(),
        names.len(),
        Vec::new(),
        (max_groups, u64::MAX),
    )
    .map_err(Refusal::code)?;
    let numbers = groups.assign(&fields(keys.clone(), &mut ctx)?, keys.len(), &mut ctx)?;
    let mut members = vec![Vec::new(); groups.len];
    for (row, group) in numbers.into_iter().enumerate() {
        members[group as usize].push(row as u64);
    }
    let parts = members
        .into_iter()
        .map(|members| {
            rows.take(row_indices(members))
                .and_then(|part| compact(part, &mut ctx))
                .map(|part| ResourceArc::new(Array::new(part)))
        })
        .collect::<Result<_, _>>()
        .map_err(read_error)?;
    let keys = groups.finish(names, &mut ctx)?;
    Ok((ResourceArc::new(Array::new(keys)), parts))
}

/// Orders the rows of `array` by the columns of `keys`, each ascending or descending. Equal rows
/// keep their order.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_sort<'a>(
    env: Env<'a>,
    array: ResourceArc<Array>,
    keys: ResourceArc<Array>,
    descending: Vec<bool>,
) -> Term<'a> {
    guarded(env, || {
        sort(&array.0, keys.0.clone(), &descending)
            .map(|sorted| ResourceArc::new(Array::new(sorted)))
    })
}

fn sort(array: &ArrayRef, keys: ArrayRef, descending: &[bool]) -> Result<ArrayRef, Atom> {
    let session = &request::executor()?.session;
    let mut ctx = session.create_execution_ctx();
    if keys.len() != array.len() {
        return Err(atoms::internal());
    }
    let rows = order(keys, descending, array.len(), &mut ctx)?;
    pick_rows(array, rows, &mut ctx)
}

fn pick_rows(array: &ArrayRef, rows: Vec<u64>, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
    array
        .take(row_indices(rows))
        .and_then(|picked| compact(picked, ctx))
        .map_err(read_error)
}

/// A key that orders like the value it stands for, with nulls last in both directions.
type Rank = (bool, u64);

/// The first `count` rows in the order of the key columns. Equal rows keep their order.
fn order(
    keys: ArrayRef,
    descending: &[bool],
    count: usize,
    ctx: &mut ExecutionCtx,
) -> Result<Vec<u64>, Atom> {
    let mut ranks = fields(keys, ctx)?
        .into_iter()
        .zip(descending)
        .map(|(key, down)| Ok(rank(&Column::read(key, ctx)?, *down)))
        .collect::<Result<Vec<_>, Atom>>()?;
    // The keys travel with their rows, so that sorting never jumps through memory. More than
    // two are folded into one from the end.
    while ranks.len() > 2 {
        if let (Some(second), Some(first)) = (ranks.pop(), ranks.pop()) {
            ranks.push(fold(&first, &second));
        }
    }
    Ok(match ranks.as_slice() {
        [only] => first_rows(only.iter().copied(), count),
        [first, second] => first_rows(first.iter().copied().zip(second.iter().copied()), count),
        _ => return Err(atoms::internal()),
    })
}

fn first_rows<K: Ord + Copy>(keys: impl Iterator<Item = K>, count: usize) -> Vec<u64> {
    let mut rows: Vec<(K, u64)> = keys.zip(0..).collect();
    if count < rows.len() {
        if count > 0 {
            rows.select_nth_unstable(count - 1);
        }
        rows.truncate(count);
    }
    rows.sort_unstable();
    rows.into_iter().map(|(_, row)| row).collect()
}

fn rank(column: &Column, descending: bool) -> Vec<Rank> {
    let flip = if descending { u64::MAX } else { 0 };
    let dictionary;
    let cells = match &column.cells {
        Cells::Fixed(cells) => cells,
        Cells::Wide(cells) => {
            dictionary = positions(cells.len(), &column.valid, |row| cells[row].as_slice());
            &dictionary
        }
        Cells::Bytes(cells) => {
            dictionary = positions(column.valid.len(), &column.valid, |row| cells.get(row));
            &dictionary
        }
    };
    let all = column.valid.all_true();
    cells
        .iter()
        .enumerate()
        .map(|(row, cell)| {
            if all || column.valid.value(row) {
                (false, cell ^ flip)
            } else {
                (true, 0)
            }
        })
        .collect()
}

/// Replaces each value by the position of its text among the distinct ones.
fn positions<'a>(rows: usize, valid: &Mask, get: impl Fn(usize) -> &'a [u8]) -> Vec<u64> {
    let mut known: HashMap<&[u8], u32> = HashMap::new();
    let mut distinct: Vec<(u64, &[u8], u32)> = Vec::new();
    let mut numbers = vec![0u64; rows];
    for (row, number) in numbers.iter_mut().enumerate() {
        if valid.value(row) {
            let value = get(row);
            *number = u64::from(*known.entry(value).or_insert_with(|| {
                let id = distinct.len() as u32;
                // Most comparisons end at the first eight bytes.
                let mut prefix = [0; 8];
                let len = value.len().min(8);
                prefix[..len].copy_from_slice(&value[..len]);
                distinct.push((u64::from_be_bytes(prefix), value, id));
                id
            }));
        }
    }
    distinct.sort_unstable();
    let mut position = vec![0u64; distinct.len()];
    for (index, (_, _, id)) in distinct.iter().enumerate() {
        position[*id as usize] = index as u64;
    }
    if !position.is_empty() {
        for number in &mut numbers {
            *number = position[*number as usize];
        }
    }
    numbers
}

/// One key that orders like two.
fn fold(first: &[Rank], second: &[Rank]) -> Vec<Rank> {
    let mut rows: Vec<(Rank, Rank, u64)> = first
        .iter()
        .zip(second)
        .zip(0..)
        .map(|((first, second), row)| (*first, *second, row))
        .collect();
    rows.sort_unstable();
    let mut folded = vec![(false, 0); rows.len()];
    let mut position = 0;
    let mut previous = None;
    for (first, second, row) in rows {
        if previous.is_some_and(|previous| previous != (first, second)) {
            position += 1;
        }
        previous = Some((first, second));
        folded[row as usize] = (false, position);
    }
    folded
}

/// The best rows seen so far, in order, beside their keys.
struct Best {
    count: usize,
    descending: Vec<bool>,
    max_bytes: u64,
    held: Option<(ArrayRef, ArrayRef)>,
}

impl Best {
    fn update(&mut self, batch: ArrayRef, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        if batch.is_empty() {
            return Ok(());
        }
        let parts = fields(batch, ctx)?;
        let [keys, rows] = parts.as_slice() else {
            return Err(atoms::internal());
        };
        let first = order(keys.clone(), &self.descending, self.count, ctx)?;
        let new_keys = pick_rows(keys, first.clone(), ctx)?;
        let (keys, rows) = match self.held.take() {
            None => (new_keys, pick_rows(rows, first, ctx)?),
            Some((held_keys, held_rows)) => {
                let known = held_keys.len() as u64;
                let keys = join(held_keys.clone(), new_keys)?;
                let chosen = order(keys.clone(), &self.descending, self.count, ctx)?;
                if chosen.iter().all(|row| *row < known) {
                    (held_keys, held_rows)
                } else {
                    let new_rows = pick_rows(rows, first, ctx)?;
                    let rows = join(held_rows, new_rows)?;
                    (
                        pick_rows(&keys, chosen.clone(), ctx)?,
                        pick_rows(&rows, chosen, ctx)?,
                    )
                }
            }
        };
        if keys.nbytes() + rows.nbytes() > self.max_bytes {
            return Err(atoms::resource_limit());
        }
        self.held = Some((keys, rows));
        Ok(())
    }
}

fn join(first: ArrayRef, second: ArrayRef) -> Result<ArrayRef, Atom> {
    let dtype = first.dtype().clone();
    ChunkedArray::try_new(vec![first, second], dtype)
        .map(IntoArray::into_array)
        .map_err(read_error)
}

/// The first `count` rows of a plan in the order of its keys. The projection holds a struct of
/// keys and the rows; so does the result, or it is nil without any row.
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
    request::submit(env, owner, timeout, async move {
        let mut ctx = lease.session().create_execution_ctx();
        let mut stream = plan.stream(&lease, false, None)?;
        let mut best = Best {
            count,
            descending,
            max_bytes,
            held: None,
        };
        while let Some(batch) = stream.next().await {
            best.update(batch.map_err(read_error)?, &mut ctx)?;
        }
        let dtype = plan.dtype().clone();
        let result = match best.held {
            None => Canonical::empty(&dtype).into_array(),
            Some((keys, rows)) => {
                let names = dtype
                    .as_struct_fields_opt()
                    .ok_or_else(atoms::internal)?
                    .names()
                    .clone();
                let len = rows.len();
                StructArray::try_new(names, vec![keys, rows], len, Validity::NonNullable)
                    .map(IntoArray::into_array)
                    .map_err(read_error)?
            }
        };
        Ok(ResourceArc::new(Array::new(result)))
    })
}
