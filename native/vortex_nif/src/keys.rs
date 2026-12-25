//! Numbers the rows of a batch by their keys, before the groups of the whole input are known.
//!
//! Most batches hold few keys. A worker gives every row a number in the order in which the keys
//! first appear in the batch, and only one row of each number has to be looked up among all
//! groups. Rows with different numbers may still have equal keys, such as `0.0` and `-0.0`: the
//! groups decide that. Rows with the same number always have equal keys.

use std::hash::{BuildHasher, Hash};

use hashbrown::hash_table::Entry;
use hashbrown::{DefaultHashBuilder, HashTable};
use rustler::Atom;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::{Dict, PrimitiveArray};
use vortex::array::{ArrayRef, ExecutionCtx, match_each_integer_ptype};
use vortex::mask::Mask;

use crate::atoms;
use crate::group::{Cells, Column};

/// Numbers up to the first are looked up in a table, also for a batch with fewer rows, and none
/// above the second.
const DENSE: usize = 4096;
const MAX_DENSE: usize = 262_144;
/// Batches with more keys than one in this many rows are numbered by the groups themselves.
const ROWS_PER_KEY: usize = 8;
/// The same for batches with more keys than this, however many rows they have. It bounds the work
/// that is done before that is known.
const MAX_KEYS: usize = 4096;
/// Texts whose numbers are remembered by their view.
const RECENT: usize = 256;

/// The rows of a batch, numbered by key.
pub struct Numbered {
    pub numbers: Vec<u32>,
    /// The first row of each number.
    pub firsts: Vec<u32>,
}

/// Numbers below `count` for the values of one key column.
struct Codes {
    codes: Vec<u32>,
    count: usize,
}

/// Returns `None` if there are many keys.
pub fn number(
    keys: &[ArrayRef],
    rows: usize,
    ctx: &mut ExecutionCtx,
) -> Result<Option<Numbered>, Atom> {
    if rows < ROWS_PER_KEY || u32::try_from(rows).is_err() {
        return Ok(None);
    }
    let mut all: Option<Codes> = None;
    for key in keys {
        let Some(next) = codes(key, rows, ctx)? else {
            return Ok(None);
        };
        all = match all {
            None => Some(next),
            Some(all) => {
                let Some(both) = combine(all, &next, rows) else {
                    return Ok(None);
                };
                Some(both)
            }
        };
    }
    Ok(all.and_then(|all| in_order(all, rows)))
}

fn dense(rows: usize) -> usize {
    rows.clamp(DENSE, MAX_DENSE)
}

/// The most keys that a batch may have.
fn limit(rows: usize) -> usize {
    (rows / ROWS_PER_KEY).min(MAX_KEYS)
}

/// Renumbers in the order in which the numbers appear.
fn in_order(all: Codes, rows: usize) -> Option<Numbered> {
    let limit = limit(rows);
    let mut firsts = Vec::new();
    let mut numbers = all.codes;
    let mut found = vec![u32::MAX; all.count];
    let mut last = (u32::MAX, 0);
    for (row, number) in numbers.iter_mut().enumerate() {
        // Sorted keys come in long runs.
        if *number != last.0 {
            let slot = &mut found[*number as usize];
            if *slot == u32::MAX {
                if firsts.len() == limit {
                    return None;
                }
                *slot = firsts.len() as u32;
                firsts.push(row as u32);
            }
            last = (*number, *slot);
        }
        *number = last.1;
    }
    Some(Numbered { numbers, firsts })
}

fn combine(left: Codes, right: &Codes, rows: usize) -> Option<Codes> {
    let Codes { mut codes, count } = left;
    let product = count.checked_mul(right.count)?;
    if product <= dense(rows) {
        let width = right.count as u32;
        for (code, right) in codes.iter_mut().zip(&right.codes) {
            *code = *code * width + right;
        }
        return Some(Codes {
            codes,
            count: product,
        });
    }
    let mut table = Table::new(rows);
    for (code, right) in codes.iter_mut().zip(&right.codes) {
        *code = table.number((*code, *right))?;
    }
    Some(Codes {
        codes,
        count: table.count(),
    })
}

/// Numbers values in a hash table, up to a limit.
struct Table<T> {
    hasher: DefaultHashBuilder,
    table: HashTable<(T, u32)>,
    limit: usize,
    last: Option<(T, u32)>,
}

impl<T: Copy + Eq + Hash> Table<T> {
    fn new(rows: usize) -> Self {
        Self {
            hasher: DefaultHashBuilder::default(),
            table: HashTable::new(),
            limit: limit(rows),
            last: None,
        }
    }

    #[inline]
    fn number(&mut self, value: T) -> Option<u32> {
        if let Some((last, number)) = self.last
            && last == value
        {
            return Some(number);
        }
        let hasher = &self.hasher;
        let count = self.table.len();
        let entry = self.table.entry(
            hasher.hash_one(value),
            |(other, _)| *other == value,
            |(other, _)| hasher.hash_one(other),
        );
        let number = match entry {
            Entry::Occupied(entry) => entry.get().1,
            Entry::Vacant(_) if count >= self.limit => return None,
            Entry::Vacant(entry) => {
                entry.insert((value, count as u32));
                count as u32
            }
        };
        self.last = Some((value, number));
        Some(number)
    }

    fn count(&self) -> usize {
        self.table.len()
    }
}

/// `value` numbers a row that is not null.
fn each(
    valid: &Mask,
    rows: usize,
    null: u32,
    mut value: impl FnMut(usize) -> Option<u32>,
) -> Option<Vec<u32>> {
    let mut codes = Vec::with_capacity(rows);
    if valid.all_true() {
        for row in 0..rows {
            codes.push(value(row)?);
        }
    } else {
        for row in 0..rows {
            codes.push(if valid.value(row) { value(row)? } else { null });
        }
    }
    Some(codes)
}

/// Gives nulls, which have the greatest number, the one after those of the `count` values.
fn nulls_last(mut codes: Vec<u32>, valid: &Mask, count: usize) -> Codes {
    if !valid.all_true() {
        for code in &mut codes {
            *code = (*code).min(count as u32);
        }
    }
    Codes {
        codes,
        count: count + 1,
    }
}

fn codes(key: &ArrayRef, rows: usize, ctx: &mut ExecutionCtx) -> Result<Option<Codes>, Atom> {
    if let Some(dict) = key.as_opt::<Dict>() {
        let count = dict.values().len();
        if count < dense(rows) {
            let column = Column::read(dict.codes().clone(), ctx)?;
            let Cells::Primitive(codes) = &column.cells else {
                return Err(atoms::internal());
            };
            return Ok(integers(codes, &column.valid, rows));
        }
    }
    let column = Column::read(key.clone(), ctx)?;
    let valid = &column.valid;
    macro_rules! hashed {
        ($value:expr) => {{
            let mut table = Table::new(rows);
            let value = $value;
            each(valid, rows, u32::MAX, |row| table.number(value(row)))
                .map(|codes| nulls_last(codes, valid, table.count()))
        }};
    }
    Ok(match &column.cells {
        Cells::Bool(bits) => each(valid, rows, 2, |row| Some(u32::from(bits.value(row))))
            .map(|codes| Codes { codes, count: 3 }),
        Cells::Primitive(values) => match values.ptype().is_int() {
            true => match integers(values, valid, rows) {
                Some(codes) => Some(codes),
                None => hashed!(|row| column.cells.fixed_at(row)),
            },
            false => hashed!(|row| column.cells.fixed_at(row)),
        },
        Cells::Decimal(_) | Cells::Uuid(_) => hashed!(|row| column.cells.wide_at(row)),
        Cells::Bytes(strings) => {
            let mut table = Table::new(rows);
            // Views are faster to compare than text.
            let mut recent = [(0u128, u32::MAX); RECENT];
            let views = strings.views();
            let codes = each(valid, rows, u32::MAX, |row| {
                let view = views[row].as_u128();
                let hash = ((view ^ (view >> 64)) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let slot = &mut recent[(hash >> 56) as usize];
                if slot.0 != view || slot.1 == u32::MAX {
                    *slot = (view, table.number(strings.get(row))?);
                }
                Some(slot.1)
            });
            codes.map(|codes| nulls_last(codes, valid, table.count()))
        }
    })
}

/// Numbers integers by their distance from the least one, if they are close to each other.
#[allow(clippy::unnecessary_cast)]
fn integers(values: &PrimitiveArray, valid: &Mask, rows: usize) -> Option<Codes> {
    match_each_integer_ptype!(values.ptype(), |T| {
        let values = values.as_slice::<T>();
        let (mut least, mut most) = (T::MAX, T::MIN);
        if valid.all_true() {
            for &value in values {
                least = least.min(value);
                most = most.max(value);
            }
        } else {
            for (row, &value) in values.iter().enumerate() {
                if valid.value(row) {
                    least = least.min(value);
                    most = most.max(value);
                }
            }
        }
        if least > most {
            // Only nulls.
            return Some(Codes {
                codes: vec![0; rows],
                count: 1,
            });
        }
        // The distance is right in 64 bits, whatever the sign.
        let range = (most as u64).wrapping_sub(least as u64);
        if range >= dense(rows) as u64 {
            return None;
        }
        let null = range as u32 + 1;
        let codes = each(valid, rows, null, |row| {
            Some((values[row] as u64).wrapping_sub(least as u64) as u32)
        })?;
        Some(Codes {
            codes,
            count: null as usize + 1,
        })
    })
}
