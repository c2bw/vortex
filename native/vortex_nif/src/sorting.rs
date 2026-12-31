//! Sorts the rows of large tables by their keys, on several threads.
//!
//! The rows are split by a sample of their keys into parts that fit the cache of a core, and each
//! part is sorted on its own. Rows with equal keys are then put in the order of the next column,
//! and many of them are split again.

use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use rustler::Atom;
use vortex::array::{match_each_signed_integer_ptype, match_each_unsigned_integer_ptype};
use vortex::dtype::half::f16;
use vortex::dtype::{DecimalType, PType};
use vortex::mask::Mask;

use crate::crew::Crew;
use crate::group::{Cells, Column, from_float, from_signed};
use crate::order::{RADIX_THRESHOLD, compare_all, positions_u32, radix_sort_u64_u32};

/// Rows below which one thread is about as fast.
pub const SPLIT_ROWS: usize = 32_768;
/// Rows that one thread counts or moves at once, unless there are too few threads.
const CHUNK_ROWS: usize = 16_384;
/// Rows of a part, on average, unless there are too many of them.
const PART_ROWS: usize = 4096;
/// The number of a part fits a byte.
const MAX_PARTS: usize = 256;
/// Sampled keys for each part.
const SAMPLES: usize = 16;
/// Values whose common start is left out of the keys.
const COMPARED: usize = 64;
/// Starts of the values by which rows are sorted before the values are ranked instead. Long ones
/// can have more in common each time.
const MAX_DEPTH: usize = 4;
/// Keys that are read at a time.
const BLOCK: usize = 256;

/// A key and its row.
pub type Entry = (u64, u32);

/// A number for each row whose order is that of the values of a column.
enum Keys<'a> {
    /// Fixed-width values.
    Values(&'a Column),
    /// The bytes that follow a common start. Those of different values can be the same.
    Starts { column: &'a Column, common: Vec<u8> },
    /// The rank of the value, by the place of the row among those to sort.
    Ranks(Vec<u32>),
}

impl<'a> Keys<'a> {
    /// The keys of `rows`, none of which are null in the column, or `None` if all values are the
    /// same. The rows were equal by `depth` other starts of their values.
    fn new(column: &'a Column, rows: &[u32], depth: usize) -> Option<Self> {
        if is_narrow(&column.cells) {
            return Some(Self::Values(column));
        }
        if all_same(&column.cells, rows) {
            return None;
        }
        if depth < MAX_DEPTH {
            return Some(Self::Starts {
                column,
                common: common_start(column, rows),
            });
        }
        let all = Mask::new_true(rows.len());
        Some(Self::Ranks(match &column.cells {
            Cells::Decimal(_) => {
                let wide: Vec<_> = rows
                    .iter()
                    .map(|&row| column.cells.wide_at(row as usize))
                    .collect();
                positions_u32(rows.len(), &all, |place| wide[place].as_slice())
            }
            Cells::Uuid(_) => positions_u32(rows.len(), &all, |place| {
                column.cells.uuid_at(rows[place] as usize)
            }),
            _ => positions_u32(rows.len(), &all, |place| {
                column.cells.bytes_at(rows[place] as usize)
            }),
        }))
    }

    /// Whether rows with the same key have the same value.
    fn exact(&self) -> bool {
        !matches!(self, Self::Starts { .. })
    }

    /// Reads the keys of `rows`, the first of which is at `place` among those to sort.
    #[allow(clippy::unnecessary_cast)]
    fn read(&self, place: usize, rows: &[u32], descending: bool, keys: &mut [u64]) {
        let flip = if descending { u64::MAX } else { 0 };
        let out = keys.iter_mut().zip(rows);
        macro_rules! read {
            ($slice:expr, $key:expr) => {{
                let values = $slice;
                out.for_each(|(key, &row)| *key = $key(values[row as usize]) ^ flip)
            }};
        }
        let column = match self {
            Self::Values(column) => column,
            Self::Starts { column, common } => {
                match &column.cells {
                    Cells::Bytes(strings) => out.for_each(|(key, &row)| {
                        *key = start(strings.get(row as usize), common) ^ flip;
                    }),
                    cells => out.for_each(|(key, &row)| {
                        *key = with_bytes(cells, row, |bytes| start(bytes, common)) ^ flip;
                    }),
                }
                return;
            }
            Self::Ranks(ranks) => {
                for (key, &rank) in keys.iter_mut().zip(&ranks[place..]) {
                    *key = u64::from(rank) ^ flip;
                }
                return;
            }
        };
        match &column.cells {
            Cells::Bool(bits) => {
                out.for_each(|(key, &row)| *key = u64::from(bits.value(row as usize)) ^ flip);
            }
            Cells::Primitive(values) => match values.ptype() {
                PType::F64 => read!(values.as_slice::<f64>(), from_float),
                PType::F32 => read!(values.as_slice::<f32>(), |v| from_float(f64::from(v))),
                PType::F16 => read!(values.as_slice::<f16>(), |v: f16| from_float(v.to_f64())),
                ptype if ptype.is_unsigned_int() => {
                    match_each_unsigned_integer_ptype!(ptype, |T| {
                        read!(values.as_slice::<T>(), |v| v as u64)
                    })
                }
                ptype => match_each_signed_integer_ptype!(ptype, |T| {
                    read!(values.as_slice::<T>(), |v| from_signed(v as i64))
                }),
            },
            Cells::Decimal(values) => {
                macro_rules! narrow {
                    ($type:ty) => {{
                        let values = values.buffer::<$type>();
                        read!(values.as_slice(), |v| from_signed(i64::from(v)))
                    }};
                }
                match values.values_type() {
                    DecimalType::I8 => narrow!(i8),
                    DecimalType::I16 => narrow!(i16),
                    DecimalType::I32 => narrow!(i32),
                    DecimalType::I64 => narrow!(i64),
                    _ => {}
                }
            }
            _ => {}
        }
    }
}

/// Whether the order of the values is that of a number for each.
fn is_narrow(cells: &Cells) -> bool {
    match cells {
        Cells::Bool(_) | Cells::Primitive(_) => true,
        Cells::Decimal(values) => matches!(
            values.values_type(),
            DecimalType::I8 | DecimalType::I16 | DecimalType::I32 | DecimalType::I64
        ),
        _ => false,
    }
}

/// Calls `with` the value of a row as bytes, which are in the order of the values.
fn with_bytes<T>(cells: &Cells, row: u32, with: impl FnOnce(&[u8]) -> T) -> T {
    let row = row as usize;
    match cells {
        Cells::Bytes(strings) => with(strings.get(row)),
        Cells::Uuid(_) => with(cells.uuid_at(row)),
        _ => with(&cells.wide_at(row)),
    }
}

/// Whether rows, none of which are null, have the same value.
fn all_same(cells: &Cells, rows: &[u32]) -> bool {
    let Some((first, rest)) = rows.split_first() else {
        return true;
    };
    with_bytes(cells, *first, |first| {
        rest.iter()
            .all(|&row| with_bytes(cells, row, |bytes| bytes == first))
    })
}

/// The start that a few of the values have in common, and so most likely nearly all of them.
fn common_start(column: &Column, rows: &[u32]) -> Vec<u8> {
    let mut common = with_bytes(&column.cells, rows[0], <[u8]>::to_vec);
    for index in 0..COMPARED {
        let row = rows[scattered(index, rows.len())];
        with_bytes(&column.cells, row, |bytes| {
            let same = common.iter().zip(bytes).take_while(|(a, b)| a == b);
            common.truncate(same.count());
        });
    }
    common
}

/// The first bytes after the `common` start as a number. Values that start otherwise come before
/// or after all others, as they do in the order of the values.
#[inline]
fn start(bytes: &[u8], common: &[u8]) -> u64 {
    let Some(rest) = bytes.strip_prefix(common) else {
        return if bytes < common { 0 } else { u64::MAX };
    };
    if let Some(start) = rest.first_chunk() {
        return u64::from_be_bytes(*start);
    }
    let mut start = [0; 8];
    for (to, from) in start.iter_mut().zip(rest) {
        *to = *from;
    }
    u64::from_be_bytes(start)
}

/// Moves the rows that are null to the end. Returns how many are not. Both keep their order.
pub fn nulls_last(rows: &mut [u32], valid: &Mask) -> usize {
    if valid.all_true() {
        return rows.len();
    }
    let mut nulls = Vec::new();
    let mut kept = 0;
    for place in 0..rows.len() {
        let row = rows[place];
        if valid.value(row as usize) {
            rows[kept] = row;
            kept += 1;
        } else {
            nulls.push(row);
        }
    }
    rows[kept..].copy_from_slice(&nulls);
    kept
}

/// Rows with equal values in the columns before `column`.
struct Run {
    places: Range<usize>,
    column: usize,
    /// How often the rows were split by the start of their values in `column`.
    depth: usize,
}

/// Puts `rows`, which ascend, in the order of the columns. Equal rows keep their order.
///
/// Takes 17 bytes for each row beside `rows`, and more only to rank long values that have much in
/// common.
pub fn sort_rows(
    rows: &mut [u32],
    columns: &[Column],
    descending: &[bool],
    crew: &Crew,
) -> Result<(), Atom> {
    let mut runs = vec![Run {
        places: 0..rows.len(),
        column: 0,
        depth: 0,
    }];
    while let Some(Run {
        places,
        column,
        depth,
    }) = runs.pop()
    {
        crew.check()?;
        let start = places.start;
        let run = &mut rows[places.clone()];
        let rest = (&columns[column..], &descending[column..]);
        let (Some(first), true) = (rest.0.first(), run.len() >= SPLIT_ROWS) else {
            tie_break(run, rest.0, rest.1, depth);
            continue;
        };
        let valid = nulls_last(run, &first.valid);
        if valid < run.len() {
            runs.push(Run {
                places: start + valid..places.end,
                column: column + 1,
                depth: 0,
            });
        }
        let run = &mut run[..valid];
        if valid < SPLIT_ROWS {
            tie_break(run, rest.0, rest.1, depth);
            continue;
        }
        let Some(keys) = Keys::new(first, run, depth) else {
            runs.push(Run {
                places: start..start + valid,
                column: column + 1,
                depth: 0,
            });
            continue;
        };
        let (column, depth) = match keys.exact() {
            true => (column + 1, 0),
            false => (column, depth + 1),
        };
        let equal = split(run, keys, rest.1[0], crew, |run| {
            tie_break(run, &columns[column..], &descending[column..], depth);
        })?;
        runs.extend(equal.into_iter().map(|places| Run {
            places: start + places.start..start + places.end,
            column,
            depth,
        }));
    }
    Ok(())
}

/// Sorts `rows` by their keys, and calls `ties` with those that have the same key. Returns the
/// places of equal rows that are too many for one thread, which are left as they were.
fn split(
    rows: &mut [u32],
    keys: Keys,
    descending: bool,
    crew: &Crew,
    ties: impl Fn(&mut [u32]) + Sync,
) -> Result<Vec<Range<usize>>, Atom> {
    let bounds = bounds(&keys, rows, descending);
    let parts = bounds.len() + 1;
    let chunk = rows.len().div_ceil(crew.threads()).max(CHUNK_ROWS);

    // The part of each row, and the number of rows of each chunk in each part.
    let mut numbers = vec![0u8; rows.len()];
    let mut counts = vec![[0usize; MAX_PARTS]; rows.len().div_ceil(chunk)];
    let chunks = rows.chunks(chunk).zip(numbers.chunks_mut(chunk));
    let chunks = chunks.zip(&mut counts).enumerate().collect();
    crew.each(chunks, |(index, ((rows, numbers), counts))| {
        let mut buffer = [0u64; BLOCK];
        let blocks = rows.chunks(BLOCK).zip(numbers.chunks_mut(BLOCK));
        for (block, (rows, numbers)) in blocks.enumerate() {
            let buffer = &mut buffer[..rows.len()];
            keys.read(index * chunk + block * BLOCK, rows, descending, buffer);
            for (number, key) in numbers.iter_mut().zip(buffer) {
                let part = bounds.partition_point(|bound| *bound <= *key);
                *number = part as u8;
                counts[part] += 1;
            }
        }
        Ok(())
    })?;

    // Each chunk moves its rows to places of its own in every part, so rows keep their order.
    let mut entries: Vec<Entry> = vec![(0, 0); rows.len()];
    let mut places: Vec<Vec<_>> = counts.iter().map(|_| Vec::with_capacity(parts)).collect();
    let mut rest = entries.as_mut_slice();
    for part in 0..parts {
        for (counts, places) in counts.iter().zip(&mut places) {
            let (mine, others) = std::mem::take(&mut rest).split_at_mut(counts[part]);
            places.push(mine.iter_mut());
            rest = others;
        }
    }
    let chunks = rows.chunks(chunk).zip(numbers.chunks(chunk));
    let chunks = chunks.zip(places).enumerate().collect();
    crew.each(chunks, |(index, ((rows, numbers), mut places))| {
        let mut buffer = [0u64; BLOCK];
        let blocks = rows.chunks(BLOCK).zip(numbers.chunks(BLOCK));
        for (block, (rows, numbers)) in blocks.enumerate() {
            let buffer = &mut buffer[..rows.len()];
            keys.read(index * chunk + block * BLOCK, rows, descending, buffer);
            for ((&key, &row), &number) in buffer.iter().zip(rows).zip(numbers) {
                if let Some(place) = places[usize::from(number)].next() {
                    *place = (key, row);
                }
            }
        }
        Ok(())
    })?;
    drop((keys, numbers));

    let mut work = Vec::with_capacity(parts);
    let mut rest = (entries.as_mut_slice(), rows);
    let mut start = 0;
    for part in 0..parts {
        let count = counts.iter().map(|counts| counts[part]).sum();
        let (entries, others) = std::mem::take(&mut rest.0).split_at_mut(count);
        let (rows, other_rows) = std::mem::take(&mut rest.1).split_at_mut(count);
        work.push((start, entries, rows));
        rest = (others, other_rows);
        start += count;
    }
    let equal = Mutex::new(Vec::new());
    crew.each(work, |(start, entries, rows)| {
        radix_sort_u64_u32(entries);
        for (row, entry) in rows.iter_mut().zip(entries.iter()) {
            *row = entry.1;
        }
        each_run(entries, |places| {
            if places.len() >= SPLIT_ROWS {
                let places = start + places.start..start + places.end;
                let mut equal = equal.lock().unwrap_or_else(PoisonError::into_inner);
                equal.push(places);
            } else {
                ties(&mut rows[places]);
            }
        });
        Ok(())
    })?;
    Ok(equal.into_inner().unwrap_or_else(PoisonError::into_inner))
}

/// The least key of each part but the first, in order. Finds them in a sample, in which a key
/// that is in many rows gets a part of its own.
fn bounds(keys: &Keys, rows: &[u32], descending: bool) -> Vec<u64> {
    let parts = (rows.len() / PART_ROWS).clamp(2, MAX_PARTS);
    let mut sample = vec![0; parts * SAMPLES];
    for (index, key) in sample.iter_mut().enumerate() {
        let place = scattered(index, rows.len());
        keys.read(
            place,
            &rows[place..=place],
            descending,
            std::slice::from_mut(key),
        );
    }
    sample.sort_unstable();
    let mut bounds: Vec<u64> = Vec::with_capacity(parts);
    for index in 1..parts {
        let key = sample[index * SAMPLES];
        match bounds.last() {
            Some(&last) if last == key => bounds.push(key.saturating_add(1)),
            Some(&last) if last > key => {}
            _ => bounds.push(key),
        }
    }
    bounds.dedup();
    bounds
}

/// A place below `count` for each index, without the pattern that every n-th row could have.
fn scattered(index: usize, count: usize) -> usize {
    let mixed = (index as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    ((u128::from(mixed) * count as u128) >> 64) as usize
}

/// Calls `found` with the places of each run of entries with one key, if there are several.
pub fn each_run(entries: &[Entry], mut found: impl FnMut(Range<usize>)) {
    let mut start = 0;
    for run in entries.chunk_by(|a, b| a.0 == b.0) {
        let end = start + run.len();
        if run.len() > 1 {
            found(start..end);
        }
        start = end;
    }
}

/// Puts `rows` in the order of the columns, and equal ones in that of their numbers. The rows
/// were equal by `depth` starts of their values in the first column.
pub fn tie_break(rows: &mut [u32], columns: &[Column], descending: &[bool], depth: usize) {
    let Some(column) = columns.first() else {
        rows.sort_unstable();
        return;
    };
    let next = (&columns[1..], &descending[1..]);
    if rows.len() <= RADIX_THRESHOLD {
        // Rows with the same start mostly have the same value, which is then compared only once.
        if depth > 0 && all_same(&column.cells, rows) {
            tie_break(rows, next.0, next.1, 0);
        } else {
            compare_all(rows, columns, descending);
        }
        return;
    }
    let valid = nulls_last(rows, &column.valid);
    let (rows, nulls) = rows.split_at_mut(valid);
    tie_break(nulls, next.0, next.1, 0);
    let Some((mut entries, exact)) = entries(column, rows, descending[0], depth) else {
        tie_break(rows, next.0, next.1, 0);
        return;
    };
    radix_sort_u64_u32(&mut entries);
    for (row, entry) in rows.iter_mut().zip(&entries) {
        *row = entry.1;
    }
    each_run(&entries, |places| match exact {
        true => tie_break(&mut rows[places], next.0, next.1, 0),
        false => tie_break(&mut rows[places], columns, descending, depth + 1),
    });
}

/// The `rows`, none of which are null in the column, with their keys, and whether only equal
/// values have the same key. Returns `None` if all values are the same.
pub fn entries(
    column: &Column,
    rows: &[u32],
    descending: bool,
    depth: usize,
) -> Option<(Vec<Entry>, bool)> {
    let keys = Keys::new(column, rows, depth)?;
    let mut entries = Vec::with_capacity(rows.len());
    let mut buffer = [0; BLOCK];
    for (block, rows) in rows.chunks(BLOCK).enumerate() {
        let buffer = &mut buffer[..rows.len()];
        keys.read(block * BLOCK, rows, descending, buffer);
        entries.extend(buffer.iter().copied().zip(rows.iter().copied()));
    }
    Some((entries, keys.exact()))
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use vortex::array::arrays::{BoolArray, DecimalArray, PrimitiveArray, VarBinViewArray};
    use vortex::array::{ArrayRef, IntoArray, VortexSessionExecute};
    use vortex::dtype::DecimalDType;

    use super::*;
    use crate::order::cmp_col_rows;
    use crate::request::Watch;

    /// Numbers without a pattern.
    fn noise(row: usize, salt: u64) -> u64 {
        let mixed = (row as u64 ^ (salt << 40)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        (mixed ^ (mixed >> 29)).wrapping_mul(0xBF58_476D_1CE4_E5B9) >> 7
    }

    fn column(array: ArrayRef) -> Column {
        let session = crate::engine::session();
        Column::read(array, &mut session.create_execution_ctx()).unwrap()
    }

    fn numbers(rows: usize, value: impl Fn(usize) -> Option<i64>) -> Column {
        column(PrimitiveArray::from_option_iter((0..rows).map(value)).into_array())
    }

    fn text(rows: usize, value: impl Fn(usize) -> Option<String>) -> Column {
        column(VarBinViewArray::from_iter_nullable_str((0..rows).map(value)).into_array())
    }

    /// Compares the order with that of the standard sort, which is stable.
    fn check(columns: &[Column]) {
        let rows = columns[0].valid.len() as u32;
        let watch = Watch::new(None);
        // All ascending, all descending, and with several columns also mixed.
        let turns: &[usize] = if columns.len() > 1 {
            &[0, 5, 7]
        } else {
            &[0, 1]
        };
        for turn in turns {
            let descending: Vec<bool> = (0..columns.len()).map(|c| turn >> c & 1 == 1).collect();
            let mut expected: Vec<u32> = (0..rows).collect();
            expected.sort_by(|&a, &b| {
                let mut orders = columns.iter().zip(&descending);
                orders
                    .find_map(|(column, &descending)| {
                        let order = cmp_col_rows(column, a as usize, b as usize, descending);
                        (order != Ordering::Equal).then_some(order)
                    })
                    .unwrap_or(Ordering::Equal)
            });
            for threads in [1, 4] {
                let mut sorted: Vec<u32> = (0..rows).collect();
                let crew = Crew::new(threads, &watch);
                sort_rows(&mut sorted, columns, &descending, &crew).unwrap();
                assert!(sorted == expected, "{descending:?} on {threads} threads");
            }
        }
    }

    const ROWS: usize = SPLIT_ROWS + SPLIT_ROWS / 4 + 77;

    #[test]
    fn numbers_with_ties_and_nulls() {
        let wide = numbers(ROWS, |row| Some(noise(row, 1) as i64 - (1 << 55)));
        let few = numbers(ROWS, |row| {
            (!noise(row, 2).is_multiple_of(5)).then(|| (noise(row, 3) % 700) as i64)
        });
        // One value in most rows, and mostly nulls.
        let one = numbers(ROWS, |row| {
            Some(match noise(row, 4) % 9 {
                0 => noise(row, 5) as i64,
                _ => i64::MAX,
            })
        });
        let nulls = numbers(ROWS, |row| (row % 11 == 3).then_some(-(row as i64 % 50)));
        let same = numbers(ROWS, |_| Some(3));
        for column in [&wide, &few, &one, &nulls, &same] {
            check(std::slice::from_ref(column));
        }
        check(&[few.clone(), wide.clone()]);
        check(&[same, one.clone(), few.clone()]);
        check(&[nulls, one, wide]);
    }

    #[test]
    fn other_types() {
        let floats = (0..ROWS).map(|row| match noise(row, 1) % 50 {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => -0.0,
            3 => 0.0,
            _ => noise(row, 2) as f64 - 1e15,
        });
        check(&[column(PrimitiveArray::from_iter(floats).into_array())]);
        let bits = BoolArray::from_iter((0..ROWS).map(|row| noise(row, 3).is_multiple_of(2)));
        let small = PrimitiveArray::from_iter((0..ROWS).map(|row| noise(row, 4) as u8));
        check(&[column(bits.into_array()), column(small.into_array())]);
        for precision in [9, 18, 30, 60] {
            let dtype = DecimalDType::new(precision, 2);
            let values = (0..ROWS).map(|row| {
                let value = (noise(row, 5) % 1_000_000_000) as i128 - 500_000_000;
                (row % 7 > 0).then(|| match precision {
                    30 => value * 1_000_000_000_000_000_000,
                    _ => value / 100,
                })
            });
            let array = match precision {
                9 => DecimalArray::from_option_iter(values.map(|v| v.map(|v| v as i32)), dtype),
                18 => DecimalArray::from_option_iter(values.map(|v| v.map(|v| v as i64)), dtype),
                30 => DecimalArray::from_option_iter(values, dtype),
                _ => {
                    let wide = values.map(|v| v.map(vortex::dtype::i256::from_i128));
                    DecimalArray::from_option_iter(wide, dtype)
                }
            };
            check(&[column(array.into_array())]);
        }
    }

    #[test]
    fn text_with_ties_and_nulls() {
        let few = text(ROWS, |row| {
            (row % 9 > 0).then(|| format!("city-{}", noise(row, 1) % 300))
        });
        let number = numbers(ROWS, |row| Some((noise(row, 2) % 1000) as i64));
        check(&[few.clone(), number.clone()]);
        check(&[number, few]);
    }

    #[test]
    fn distinct_text() {
        // Some values are shorter than what the others have in common, or start otherwise.
        let named = text(ROWS, |row| match noise(row, 1) % 200 {
            0 => None,
            1 => Some(String::new()),
            2 => Some("user".into()),
            3 => Some("zz".into()),
            _ => Some(format!("user-{}", noise(row, 2) % 100_000_000)),
        });
        // More in common than fits a key, more than once, and most of them the same.
        let long = text(ROWS, |row| {
            Some(match noise(row, 3) % 10 {
                0..5 => "https://example.com/".into(),
                5 => format!("https://example.com/{:0>300}", noise(row, 4) % 9),
                _ => format!(
                    "https://example.com/{:0>40}/{:0>40}",
                    noise(row, 5) % 3,
                    noise(row, 6) % 50_000,
                ),
            })
        });
        // Values that only differ in how many zero bytes they end with.
        let zeros = text(ROWS, |row| Some("\0".repeat(noise(row, 7) as usize % 60)));
        for column in [&named, &long, &zeros] {
            check(std::slice::from_ref(column));
        }
        let number = numbers(ROWS, |row| Some((noise(row, 8) % 3) as i64));
        check(&[number.clone(), long.clone()]);
        check(&[long, number, named]);
    }
}
