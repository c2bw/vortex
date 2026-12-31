//! The distinct values of many groups.
//!
//! They are pairs of a group and a value, divided into shards by their hash. As their order does
//! not matter, several workers can add those of different batches at the same time. The pairs are
//! only counted in the end, so that no counts have to be shared.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_buffer::i256;
use hashbrown::HashTable;
use hashbrown::hash_table::Entry;
use rustler::Atom;
use vortex::array::{
    match_each_decimal_value_type, match_each_signed_integer_ptype,
    match_each_unsigned_integer_ptype,
};
use vortex::dtype::PType;
use vortex::dtype::half::f16;
use vortex::mask::{AllOr, Mask};
use vortex::scalar::DecimalValue;

use crate::group::{
    Cells, DISTINCT_BYTES, DISTINCT_FIXED, distinct_bytes_hasher, distinct_seed, from_decimal,
    from_float, from_signed, hash_bytes, mix_u64,
};
use crate::request::Watch;
use crate::{atoms, parallel};

const SHARDS: usize = 16;
/// Pairs that are sorted by shard at a time, so that each lock is taken for many of them.
const TILE: usize = 16_384;

fn pair_hash(value: impl Into<u64>, group: u32) -> u64 {
    let seed = distinct_seed();
    mix_u64(mix_u64(value.into(), seed) ^ u64::from(group), seed)
}

fn shard(hash: u64) -> usize {
    // The table uses the lowest and the highest bits.
    (hash >> 32) as usize % SHARDS
}

/// The bytes that pairs may take, together with what else a query holds.
pub struct Budget {
    held: AtomicU64,
    rest: AtomicU64,
    max: u64,
}

impl Budget {
    pub fn new(max: u64) -> Self {
        Self {
            held: AtomicU64::new(0),
            rest: AtomicU64::new(0),
            max,
        }
    }

    /// The bytes of the pairs that were added.
    pub fn held(&self) -> u64 {
        self.held.load(Ordering::Relaxed)
    }

    /// Says how many bytes everything else takes now.
    pub fn set_rest(&self, bytes: u64) -> Result<(), Atom> {
        self.rest.store(bytes, Ordering::Relaxed);
        if self.add(0) {
            Ok(())
        } else {
            Err(atoms::resource_limit())
        }
    }

    fn left(&self) -> u64 {
        let used = self
            .held()
            .saturating_add(self.rest.load(Ordering::Relaxed));
        self.max.saturating_sub(used)
    }

    /// Counts more pairs. Returns whether everything fits now.
    fn add(&self, bytes: u64) -> bool {
        self.held.fetch_add(bytes, Ordering::Relaxed);
        let used = self
            .held()
            .saturating_add(self.rest.load(Ordering::Relaxed));
        used <= self.max
    }
}

/// The pairs with some hashes.
pub trait Shard: Default + Send {
    /// The value, or a hash of its bytes.
    type Value: Copy + Into<u64>;

    /// Adds a pair, with the `bytes` of the value if it has any. Returns by how many bytes the
    /// shard grew.
    fn insert(&mut self, value: Self::Value, group: u32, bytes: &[u8]) -> Result<u64, Atom>;

    fn len(&self) -> usize;

    fn groups(&self) -> impl Iterator<Item = u32>;

    /// Adds the pairs to `into`, with other numbers for their groups.
    fn insert_into(
        self,
        into: &Pairs<Self>,
        groups: &[u32],
        watch: &Watch,
        budget: &Budget,
    ) -> Result<(), Atom>;
}

/// Values of up to 64 bits.
#[derive(Default)]
pub struct Fixed(HashTable<(u64, u32)>);

impl Shard for Fixed {
    type Value = u64;

    #[inline]
    fn insert(&mut self, value: u64, group: u32, _bytes: &[u8]) -> Result<u64, Atom> {
        let entry = self.0.entry(
            pair_hash(value, group),
            |&pair| pair == (value, group),
            |&(value, group)| pair_hash(value, group),
        );
        Ok(match entry {
            Entry::Occupied(_) => 0,
            Entry::Vacant(place) => {
                place.insert((value, group));
                DISTINCT_FIXED as u64
            }
        })
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn groups(&self) -> impl Iterator<Item = u32> {
        self.0.iter().map(|&(_, group)| group)
    }

    fn insert_into(
        self,
        into: &Pairs<Self>,
        groups: &[u32],
        watch: &Watch,
        budget: &Budget,
    ) -> Result<(), Atom> {
        let pairs = self.0.into_iter();
        let pairs = pairs.map(|(value, group)| (value, groups[group as usize], ()));
        into.insert(pairs, |()| [], watch, budget)
    }
}

/// With 16 bytes, more of a table fits into the cache of a processor. That counts most when many
/// callers share the memory.
struct Pair {
    /// Half a hash of the value alone, so that neither growing the table nor other numbers for
    /// the groups need the value.
    value: u32,
    group: u32,
    at: TextAt,
}

const SLAB_BITS: u32 = 20;
const SLAB: usize = 1 << SLAB_BITS;
const LEN: usize = size_of::<u32>();

/// The number of a slab, and the place in it.
#[derive(Clone, Copy)]
struct TextAt(u64);

/// Values in slabs of up to 1 MiB, or of their own if they are longer, each after its length.
#[derive(Default)]
struct Texts(Vec<Vec<u8>>);

impl Texts {
    #[inline]
    fn get(&self, at: TextAt) -> &[u8] {
        let slab = &self.0[(at.0 >> SLAB_BITS) as usize][at.0 as usize % SLAB..];
        let (len, rest) = slab.split_at(LEN);
        let len = len
            .iter()
            .rev()
            .fold(0, |len, byte| len << 8 | usize::from(*byte));
        &rest[..len]
    }

    #[inline]
    fn push(&mut self, bytes: &[u8]) -> Result<TextAt, Atom> {
        let len = u32::try_from(bytes.len()).map_err(|_| atoms::resource_limit())?;
        let size = LEN + bytes.len();
        let full = |slab: &Vec<u8>| slab.len() >= SLAB || slab.capacity() - slab.len() < size;
        if self.0.last().is_none_or(full) {
            // The first ones are smaller, as there are many shards and most stay small.
            let usual = (1024 << self.0.len().min(10)).min(SLAB);
            self.0.push(Vec::with_capacity(usual.max(size)));
        }
        let number = self.0.len() - 1;
        let slab = &mut self.0[number];
        let at = (number as u64) << SLAB_BITS | slab.len() as u64;
        slab.extend_from_slice(&len.to_le_bytes());
        slab.extend_from_slice(bytes);
        Ok(TextAt(at))
    }
}

/// Text, bytes and wide numbers.
#[derive(Default)]
pub struct Bytes {
    table: HashTable<Pair>,
    texts: Texts,
}

impl Shard for Bytes {
    type Value = u32;

    #[inline]
    fn insert(&mut self, value: u32, group: u32, bytes: &[u8]) -> Result<u64, Atom> {
        let texts = &self.texts;
        let entry = self.table.entry(
            pair_hash(value, group),
            |pair| pair.value == value && pair.group == group && texts.get(pair.at) == bytes,
            |pair| pair_hash(pair.value, pair.group),
        );
        Ok(match entry {
            Entry::Occupied(_) => 0,
            Entry::Vacant(place) => {
                let at = self.texts.push(bytes)?;
                place.insert(Pair { value, group, at });
                bytes.len() as u64 + DISTINCT_BYTES as u64
            }
        })
    }

    fn len(&self) -> usize {
        self.table.len()
    }

    fn groups(&self) -> impl Iterator<Item = u32> {
        self.table.iter().map(|pair| pair.group)
    }

    fn insert_into(
        self,
        into: &Pairs<Self>,
        groups: &[u32],
        watch: &Watch,
        budget: &Budget,
    ) -> Result<(), Atom> {
        let pairs = self.table.into_iter();
        let pairs = pairs.map(|pair| (pair.value, groups[pair.group as usize], pair.at));
        into.insert(pairs, |at| self.texts.get(at), watch, budget)
    }
}

/// The distinct values of each group. Clones share them.
pub struct Pairs<S> {
    shards: Arc<Vec<Mutex<S>>>,
    groups: usize,
}

impl<S> Clone for Pairs<S> {
    fn clone(&self) -> Self {
        Self {
            shards: self.shards.clone(),
            groups: self.groups,
        }
    }
}

fn lock<S>(shard: &Mutex<S>) -> MutexGuard<'_, S> {
    shard.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<S: Shard> Pairs<S> {
    pub fn new() -> Self {
        Self {
            shards: Arc::new((0..SHARDS).map(|_| Mutex::default()).collect()),
            groups: 0,
        }
    }

    pub fn resize(&mut self, groups: usize) {
        self.groups = groups;
    }

    /// The number of values of each group.
    pub fn counts(&self) -> Vec<u64> {
        let mut counts = vec![0; self.groups];
        for shard in self.shards.iter() {
            for group in lock(shard).groups() {
                counts[group as usize] += 1;
            }
        }
        counts
    }

    /// Adds the pairs of a later part, whose groups are numbered by `groups` here. Returns by how
    /// many bytes the pairs grew.
    pub fn merge(&self, other: &Self, groups: &[u32], watch: &Watch) -> Result<u64, Atom> {
        let shards: Vec<S> = other
            .shards
            .iter()
            .map(|shard| std::mem::take(&mut *lock(shard)))
            .collect();
        let budget = Budget::new(u64::MAX);
        let threads = parallel::threads(shards.iter().map(S::len).sum());
        parallel::each(threads, shards, |shard| {
            shard.insert_into(self, groups, watch, &budget)
        })?;
        Ok(budget.held())
    }

    /// Adds pairs of a value, or its hash, and a group, with what `bytes` needs to find the value.
    fn insert<T: Copy, B: AsRef<[u8]>>(
        &self,
        mut pairs: impl Iterator<Item = (S::Value, u32, T)>,
        bytes: impl Fn(T) -> B,
        watch: &Watch,
        budget: &Budget,
    ) -> Result<(), Atom> {
        // A little more than a shard gets of a tile on average.
        let room = pairs.size_hint().0.min(TILE) * 5 / 4 / SHARDS;
        let mut sorted: [Vec<(S::Value, u32, T)>; SHARDS] =
            std::array::from_fn(|_| Vec::with_capacity(room));
        loop {
            watch.check()?;
            let mut last = None;
            for pair in pairs.by_ref().take(TILE) {
                let shard = shard(pair_hash(pair.0, pair.1));
                sorted[shard].push(pair);
                last = Some(shard);
            }
            // Workers start at different shards, so that they seldom wait for each other.
            let Some(start) = last else {
                return Ok(());
            };
            for place in 0..SHARDS {
                let place = (start + place) % SHARDS;
                if sorted[place].is_empty() {
                    continue;
                }
                if !self.insert_in(place, sorted[place].drain(..), &bytes, budget)? {
                    return Err(atoms::resource_limit());
                }
            }
        }
    }

    /// Adds pairs of one shard. Returns false if they do not fit, after which some are missing.
    fn insert_in<T, B: AsRef<[u8]>>(
        &self,
        place: usize,
        pairs: impl Iterator<Item = (S::Value, u32, T)>,
        bytes: impl Fn(T) -> B,
        budget: &Budget,
    ) -> Result<bool, Atom> {
        let left = budget.left();
        let mut added = 0;
        let mut shard = lock(&self.shards[place]);
        for (value, group, at) in pairs {
            added += shard.insert(value, group, bytes(at).as_ref())?;
            if added > left {
                // Final, as what else is held may shrink before it is looked at again.
                budget.add(added);
                return Ok(false);
            }
        }
        drop(shard);
        Ok(budget.add(added))
    }
}

/// The rows of a mask.
fn rows(valid: &Mask) -> impl Iterator<Item = usize> {
    let (all, some) = match valid.bit_buffer() {
        AllOr::All => (valid.len(), None),
        AllOr::None => (0, None),
        AllOr::Some(bits) => (0, Some(bits.set_indices())),
    };
    (0..all).chain(some.into_iter().flatten())
}

impl Pairs<Fixed> {
    /// Adds the `valid` cells to the groups of their rows.
    #[allow(clippy::unnecessary_cast)]
    pub fn update(
        &self,
        cells: &Cells,
        valid: &Mask,
        groups: &[u32],
        watch: &Watch,
        budget: &Budget,
    ) -> Result<(), Atom> {
        macro_rules! add {
            ($encode:expr) => {{
                let pairs = rows(valid).map(|row| ($encode(row), groups[row], ()));
                self.insert(pairs, |()| [], watch, budget)
            }};
        }
        match cells {
            Cells::Bool(bits) => add!(|row| u64::from(bits.value(row))),
            Cells::Primitive(values) => match values.ptype() {
                PType::F64 => {
                    let values = values.as_slice::<f64>();
                    add!(|row: usize| from_float(values[row]))
                }
                PType::F32 => {
                    let values = values.as_slice::<f32>();
                    add!(|row: usize| from_float(f64::from(values[row])))
                }
                PType::F16 => {
                    let values = values.as_slice::<f16>();
                    add!(|row: usize| from_float(values[row].to_f64()))
                }
                ptype if ptype.is_unsigned_int() => {
                    match_each_unsigned_integer_ptype!(ptype, |T| {
                        let values = values.as_slice::<T>();
                        add!(|row: usize| values[row] as u64)
                    })
                }
                ptype => match_each_signed_integer_ptype!(ptype, |T| {
                    let values = values.as_slice::<T>();
                    add!(|row: usize| from_signed(values[row] as i64))
                }),
            },
            _ => Err(atoms::internal()),
        }
    }
}

impl Pairs<Bytes> {
    /// Adds the `valid` cells to the groups of their rows.
    pub fn update(
        &self,
        cells: &Cells,
        valid: &Mask,
        groups: &[u32],
        watch: &Watch,
        budget: &Budget,
    ) -> Result<(), Atom> {
        let hasher = distinct_bytes_hasher();
        macro_rules! add {
            ($get:expr) => {{
                let get = $get;
                let pairs = rows(valid).map(|row| {
                    let value = get(row);
                    (hash_bytes(hasher, value.as_ref()) as u32, groups[row], row)
                });
                self.insert(pairs, &get, watch, budget)
            }};
        }
        match cells {
            Cells::Bytes(strings) => add!(|row: usize| strings.get(row)),
            Cells::Uuid(_) => add!(|row: usize| cells.uuid_at(row)),
            Cells::Decimal(values) => {
                match_each_decimal_value_type!(values.values_type(), |T| {
                    let values = values.buffer::<T>();
                    add!(|row: usize| {
                        let wide = DecimalValue::from(values[row]).cast::<vortex::dtype::i256>();
                        from_decimal(wide.map_or(i256::ZERO, i256::from))
                    })
                })
            }
            _ => Err(atoms::internal()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EACH: u64 = DISTINCT_FIXED as u64;

    fn pairs(count: u64) -> impl Iterator<Item = (u64, u32, ())> {
        (0..count).map(|value| (value, 0, ()))
    }

    #[test]
    fn pairs_that_fit_are_all_added() {
        let shards = Pairs::<Fixed>::new();
        let budget = Budget::new(100 * EACH);
        let added = shards.insert_in(0, pairs(100), |()| [], &budget);
        assert!(added.is_ok_and(|all| all));
        assert_eq!(lock(&shards.shards[0]).len(), 100);
        assert_eq!(budget.held(), 100 * EACH);
    }

    #[test]
    fn missing_pairs_are_reported_when_the_rest_shrinks_meanwhile() {
        let shards = Pairs::<Fixed>::new();
        let budget = Budget::new(100 * EACH);
        // Nothing is left when the first pair is added, and enough for all right after that.
        budget.rest.store(100 * EACH, Ordering::Relaxed);
        let bytes = |()| {
            budget.rest.store(0, Ordering::Relaxed);
            []
        };
        let added = shards.insert_in(0, pairs(100), bytes, &budget);
        assert!(lock(&shards.shards[0]).len() < 100);
        assert!(added.is_ok_and(|all| !all));
        assert_eq!(budget.held(), EACH);
    }

    #[test]
    fn values_of_any_length_are_found_again() {
        let mut texts = Texts::default();
        let lengths = [
            0,
            1,
            1_000,
            1_020,
            1_021,
            SLAB - LEN,
            SLAB,
            SLAB + 1,
            3,
            70_000,
        ];
        let value = |n: usize| vec![n as u8; lengths[n % lengths.len()]];
        let places: Vec<_> = (0..200).map(|n| texts.push(&value(n)).unwrap()).collect();
        for (n, at) in places.into_iter().enumerate() {
            assert!(texts.get(at) == value(n), "value {n}");
        }
        assert_eq!(size_of::<Pair>(), 16);
    }
}
