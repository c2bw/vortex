//! Grouping and combined aggregates.
//!
//! Columns stay zero-copy in their canonical Vortex representations (`PrimitiveArray`,
//! `BitBuffer`, `DecimalArray`, `VarBinViewArray`), with monotonic `u64` encodings used on the
//! fly when hashing or ordering fixed-width values.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow_buffer::i256;
use futures::StreamExt;
use hashbrown::hash_table::Entry;
use hashbrown::{DefaultHashBuilder, HashMap, HashTable};
use rustler::{Atom, Encoder, Env, LocalPid, Resource, ResourceArc, Term};
use tokio::task::JoinHandle;
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::chunked::ChunkedArraySlotsExt;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::fixed_size_list::FixedSizeListArrayExt;
use vortex::array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
use vortex::array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::varbinview::BinaryView;
use vortex::array::arrays::{
    BoolArray, Chunked, ChunkedArray, ConstantArray, DecimalArray, Dict, ExtensionArray,
    FixedSizeListArray, PrimitiveArray, Struct, StructArray, VarBinViewArray,
};
use vortex::array::buffer::BufferHandle;
use vortex::array::builders::{ArrayBuilder, VarBinViewBuilder, builder_with_capacity_in};
use vortex::array::builtins::ArrayBuiltins;
use vortex::array::validity::Validity;
use vortex::array::{
    ArrayRef, ArrayView, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute,
    match_each_decimal_value_type, match_each_integer_ptype, match_each_signed_integer_ptype,
    match_each_unsigned_integer_ptype,
};
use vortex::buffer::{BitBuffer, BitBufferMut, Buffer, BufferAllocatorRef, ByteBuffer};
use vortex::dtype::half::f16;
use vortex::dtype::{DType, DecimalDType, FieldNames, MAX_PRECISION, Nullability, PType};
use vortex::expr::BoundExpression;
use vortex::file::VortexFile;
use vortex::mask::{AllOr, Mask};
use vortex::scalar::{DecimalValue, Scalar};

use crate::compact::compact;
use crate::distinct::{self, Budget, Pairs};
use crate::hooks::Fault;
use crate::keys::{Numbered, number};
use crate::local::read_error;
use crate::lookup::{BytesIndex, Hashed, Lookups, Repeats, changes, encode};
use crate::order::{row_indices, row_indices_u32};
use crate::request::{Watch, caught, guarded};
use crate::scan::Plan;
use crate::{Array, EncodedArray, atoms, convert, nesting, parallel, request, stats, sums};

pub const SIGN: u64 = 1 << 63;
pub const WIDE: usize = 32;

const ARENA_SLAB_SIZE: usize = 1024 * 1024;
const DENSE_MAX_RANGE: usize = 262_144;
const DENSE_UNCONDITIONAL_RANGE: usize = 4096;
const MOMENTS_TILE: usize = 2048;
/// Rows of a batch from which its share of distinct keys counts for the next ones.
const MANY_KEYS_ROWS: usize = 1024;
/// Batches whose keys are being looked up. More take memory, but hardly less time.
const WAITING: usize = 2;
/// Columns whose distinct values are being added to their groups, with a bound for the same reason.
const INSERTS: usize = 8;
/// Rows of a batch that show whether its values often repeat.
const REPEATS_SAMPLE: usize = 1024;
/// Keys that are looked up at a time.
const LOOKUP_ROWS: usize = 65_536;
const DISTINCT_SHARDS: usize = 8;
const DISTINCT_TILE: usize = 16_384;
const DISTINCT_MERGE_PARALLEL_THRESHOLD: usize = 16_384;

static DISTINCT_SEED: OnceLock<u64> = OnceLock::new();
static DISTINCT_BYTES_HASHER: OnceLock<DefaultHashBuilder> = OnceLock::new();

#[inline(always)]
pub fn distinct_seed() -> u64 {
    *DISTINCT_SEED.get_or_init(|| DefaultHashBuilder::default().hash_one(0u64))
}

#[inline(always)]
pub fn distinct_bytes_hasher() -> &'static DefaultHashBuilder {
    DISTINCT_BYTES_HASHER.get_or_init(DefaultHashBuilder::default)
}

#[inline(always)]
pub fn mix_u64(k: u64, seed: u64) -> u64 {
    let mut h = (k ^ seed).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

#[inline(always)]
fn distinct_shard(hash: u64) -> usize {
    ((hash >> 48) as usize) & (DISTINCT_SHARDS - 1)
}

#[inline]
pub fn from_signed(value: i64) -> u64 {
    value as u64 ^ SIGN
}

#[inline]
pub fn to_signed(cell: u64) -> i64 {
    (cell ^ SIGN) as i64
}

/// Orders like the float, with one zero and one NaN, which comes last.
#[inline]
pub fn from_float(value: f64) -> u64 {
    let bits = if value.is_nan() {
        f64::NAN.to_bits() & !SIGN
    } else {
        // Adding zero turns -0.0 into 0.0.
        (value + 0.0).to_bits()
    };
    if bits & SIGN == 0 { bits | SIGN } else { !bits }
}

#[inline]
pub fn to_float(cell: u64) -> f64 {
    f64::from_bits(if cell & SIGN == 0 {
        !cell
    } else {
        cell & !SIGN
    })
}

#[inline]
pub fn from_decimal(value: i256) -> [u8; WIDE] {
    let mut bytes = value.to_be_bytes();
    bytes[0] ^= 0x80;
    bytes
}

#[inline]
pub fn to_decimal(mut bytes: [u8; WIDE]) -> i256 {
    bytes[0] ^= 0x80;
    i256::from_be_bytes(bytes)
}

#[derive(Clone)]
pub enum Cells {
    Bool(BitBuffer),
    Primitive(PrimitiveArray),
    Decimal(DecimalArray),
    Bytes(Strings),
    /// Flat `u8` buffer of `16 * rows` bytes from a UUID `FixedSizeListArray`.
    Uuid(PrimitiveArray),
}

impl Cells {
    #[inline]
    pub fn is_fixed(&self) -> bool {
        matches!(self, Self::Bool(_) | Self::Primitive(_))
    }

    #[inline]
    #[allow(clippy::unnecessary_cast)]
    pub fn fixed_at(&self, row: usize) -> u64 {
        match self {
            Self::Bool(bits) => u64::from(bits.value(row)),
            Self::Primitive(prim) => match prim.ptype() {
                PType::F16 => from_float(prim.as_slice::<f16>()[row].to_f64()),
                PType::F32 => from_float(f64::from(prim.as_slice::<f32>()[row])),
                PType::F64 => from_float(prim.as_slice::<f64>()[row]),
                ptype if ptype.is_unsigned_int() => {
                    match_each_unsigned_integer_ptype!(ptype, |T| {
                        prim.as_slice::<T>()[row] as u64
                    })
                }
                ptype => match_each_signed_integer_ptype!(ptype, |T| {
                    from_signed(prim.as_slice::<T>()[row] as i64)
                }),
            },
            _ => 0,
        }
    }

    #[inline]
    pub fn wide_at(&self, row: usize) -> [u8; WIDE] {
        match self {
            Self::Decimal(array) => match_each_decimal_value_type!(array.values_type(), |T| {
                // `buffer` would count a reference for each value, for which threads wait.
                let bytes = array.buffer_handle().as_host().as_slice();
                let bytes = &bytes[row * size_of::<T>()..][..size_of::<T>()];
                // SAFETY: The bytes are those of one value of the type that the buffer holds,
                // which is an integer.
                let value = unsafe { bytes.as_ptr().cast::<T>().read_unaligned() };
                let wide = DecimalValue::from(value)
                    .cast::<vortex::dtype::i256>()
                    .map(i256::from)
                    .unwrap_or(i256::ZERO);
                from_decimal(wide)
            }),
            Self::Uuid(bytes) => {
                let mut cell = [0u8; WIDE];
                let start = row * 16;
                cell[..16].copy_from_slice(&bytes.as_slice::<u8>()[start..start + 16]);
                cell
            }
            _ => [0u8; WIDE],
        }
    }

    #[inline]
    pub fn uuid_at(&self, row: usize) -> &[u8] {
        match self {
            Self::Uuid(bytes) => {
                let start = row * 16;
                &bytes.as_slice::<u8>()[start..start + 16]
            }
            _ => &[],
        }
    }

    #[inline]
    pub fn bytes_at(&self, row: usize) -> &[u8] {
        match self {
            Self::Bytes(strings) => strings.get(row),
            _ => &[],
        }
    }
}

#[derive(Clone)]
pub struct Strings {
    array: VarBinViewArray,
    buffers: Vec<ByteBuffer>,
}

impl Strings {
    /// Two views are equal only if their values are, and mostly also the other way round.
    pub fn views(&self) -> &[BinaryView] {
        self.array.views()
    }

    #[inline]
    pub fn get(&self, row: usize) -> &[u8] {
        let view = &self.array.views()[row];
        if view.is_inlined() {
            view.as_inlined().value()
        } else {
            let view = view.as_view();
            &self.buffers[view.buffer_index as usize].as_slice()[view.as_range()]
        }
    }
}

#[derive(Clone)]
pub struct Column {
    pub cells: Cells,
    pub valid: Mask,
}

impl Column {
    pub fn read(array: ArrayRef, ctx: &mut ExecutionCtx) -> Result<Self, Atom> {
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
        Canonical::Bool(array) => Cells::Bool(array.to_bit_buffer()),
        Canonical::Primitive(array) => Cells::Primitive(array),
        Canonical::Decimal(array) => Cells::Decimal(array),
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
            Cells::Uuid(bytes)
        }
        Canonical::Extension(array) => return cells(array.storage_array().clone(), ctx),
        _ => return Err(atoms::unsupported_type()),
    })
}

/// The fields of a batch, which is a struct without nulls of its own.
pub fn fields(batch: ArrayRef, ctx: &mut ExecutionCtx) -> Result<Vec<ArrayRef>, Atom> {
    match batch.execute::<Canonical>(ctx).map_err(read_error)? {
        Canonical::Struct(array) => Ok(array.iter_unmasked_fields().cloned().collect()),
        _ => Err(atoms::internal()),
    }
}

/// Estimated bytes that a hash set takes for one entry, whose free places it includes. An entry
/// with bytes of its own also takes those.
pub const DISTINCT_FIXED: i64 = 28;
pub const DISTINCT_BYTES: i64 = 48;
/// The same for the group of a key.
const GROUP_FIXED: usize = 28;
pub const GROUP_BYTES: usize = 56;

/// Chunked byte arena backed by slabs of up to 1 MiB, eliminating per-string heap allocations and 2×
/// resize spikes.
#[derive(Clone, Copy)]
pub struct ArenaRef {
    pub slab: u32,
    pub offset: u32,
    len: u32,
}

#[derive(Default)]
pub struct ByteArena {
    slabs: Vec<Vec<u8>>,
}

impl ByteArena {
    pub fn into_slabs(self) -> Vec<Vec<u8>> {
        self.slabs
    }

    #[inline]
    pub fn get(&self, r: ArenaRef) -> &[u8] {
        let start = r.offset as usize;
        let end = start + r.len as usize;
        &self.slabs[r.slab as usize][start..end]
    }

    #[inline]
    pub fn push(&mut self, bytes: &[u8]) -> Result<ArenaRef, Atom> {
        let len = u32::try_from(bytes.len()).map_err(|_| atoms::resource_limit())?;
        let need_new = self
            .slabs
            .last()
            .is_none_or(|slab| slab.capacity() - slab.len() < bytes.len());
        if need_new {
            // The first ones are smaller, as there are many arenas and most stay small.
            let size = (1024 << self.slabs.len().min(10)).min(ARENA_SLAB_SIZE);
            self.slabs.push(Vec::with_capacity(size.max(bytes.len())));
        }
        let slab_idx = self.slabs.len() - 1;
        let slab = &mut self.slabs[slab_idx];
        let offset = u32::try_from(slab.len()).map_err(|_| atoms::resource_limit())?;
        slab.extend_from_slice(bytes);
        Ok(ArenaRef {
            slab: u32::try_from(slab_idx).map_err(|_| atoms::resource_limit())?,
            offset,
            len,
        })
    }
}

#[inline]
pub fn hash_bytes(hasher: &DefaultHashBuilder, bytes: &[u8]) -> u64 {
    hasher.hash_one(bytes)
}

/// Direct-indexed lookup for small-range integer/bool keys, with seamless fallback to `HashMap`.
enum FixedLookup {
    Empty,
    Dense {
        base: u64,
        slots: Vec<u32>,
    },
    Hash(HashMap<u64, u32>),
    /// The same for merging many keys, which several threads do. They are divided by their hash.
    Sharded(Vec<HashTable<(u64, u32)>>),
}

const FIXED_SHARDS: usize = 16;
/// A key that has no group yet.
const NEW: u32 = u32::MAX;

fn fixed_shard(hash: u64) -> usize {
    // The table uses the lowest and the highest bits.
    (hash >> 32) as usize % FIXED_SHARDS
}

struct FixedIndex {
    lookup: FixedLookup,
    dense_eligible: bool,
    null: Option<u32>,
    /// Keys in group-ID order (`None` for the null group).
    order: Vec<Option<u64>>,
}

impl FixedIndex {
    fn new(dense_eligible: bool) -> Self {
        Self {
            lookup: if dense_eligible {
                FixedLookup::Empty
            } else {
                FixedLookup::Hash(HashMap::new())
            },
            dense_eligible,
            null: None,
            order: Vec::new(),
        }
    }

    fn spill_dense_to_hash(&mut self) {
        let mut map = HashMap::with_capacity(self.order.len());
        for (group, key) in self.order.iter().enumerate() {
            if let Some(cell) = *key {
                map.insert(cell, group as u32);
            }
        }
        self.lookup = FixedLookup::Hash(map);
    }

    fn init_dense_or_hash(&mut self, min_key: u64, max_key: u64, sample_rows: usize) {
        let span = max_key - min_key;
        if span < DENSE_UNCONDITIONAL_RANGE as u64
            || (span < DENSE_MAX_RANGE as u64 && sample_rows as u64 * 2 >= span)
        {
            self.lookup = FixedLookup::Dense {
                base: min_key,
                slots: vec![0u32; (span + 1) as usize],
            };
        } else {
            self.lookup = FixedLookup::Hash(HashMap::new());
        }
    }

    /// Inserts or looks up a single non-null `cell`, updating `held` if a new group is created.
    #[inline]
    fn get_or_insert(&mut self, cell: u64, held: &mut u64) -> u32 {
        match &mut self.lookup {
            FixedLookup::Empty => {
                if self.dense_eligible {
                    self.lookup = FixedLookup::Dense {
                        base: cell,
                        slots: vec![0u32; 1],
                    };
                } else {
                    self.lookup = FixedLookup::Hash(HashMap::new());
                }
                self.get_or_insert(cell, held)
            }
            FixedLookup::Dense { base, slots } => {
                let idx = cell.wrapping_sub(*base);
                if idx < slots.len() as u64 {
                    let slot = &mut slots[idx as usize];
                    if *slot != 0 {
                        return *slot - 1;
                    }
                    let group = self.order.len() as u32;
                    self.order.push(Some(cell));
                    *held += GROUP_FIXED as u64;
                    *slot = group + 1;
                    return group;
                }
                let old_min = *base;
                let old_max = old_min + (slots.len() as u64 - 1);
                let new_min = old_min.min(cell);
                let new_max = old_max.max(cell);
                if new_max - new_min < DENSE_MAX_RANGE as u64 {
                    let new_len = (new_max - new_min + 1) as usize;
                    if new_min == old_min {
                        slots.resize(new_len, 0);
                    } else {
                        let shift = (old_min - new_min) as usize;
                        let mut grown = vec![0u32; new_len];
                        grown[shift..shift + slots.len()].copy_from_slice(slots);
                        *base = new_min;
                        *slots = grown;
                    }
                    let slot = &mut slots[(cell - *base) as usize];
                    let group = self.order.len() as u32;
                    self.order.push(Some(cell));
                    *held += GROUP_FIXED as u64;
                    *slot = group + 1;
                    group
                } else {
                    self.spill_dense_to_hash();
                    self.get_or_insert(cell, held)
                }
            }
            FixedLookup::Hash(groups) => {
                if let Some(&group) = groups.get(&cell) {
                    return group;
                }
                let group = self.order.len() as u32;
                self.order.push(Some(cell));
                *held += GROUP_FIXED as u64;
                groups.insert(cell, group);
                group
            }
            FixedLookup::Sharded(shards) => {
                let seed = distinct_seed();
                let hash = mix_u64(cell, seed);
                match shards[fixed_shard(hash)].entry(
                    hash,
                    |&(key, _)| key == cell,
                    |&(key, _)| mix_u64(key, seed),
                ) {
                    Entry::Occupied(known) => known.get().1,
                    Entry::Vacant(place) => {
                        let group = self.order.len() as u32;
                        self.order.push(Some(cell));
                        *held += GROUP_FIXED as u64;
                        place.insert((cell, group));
                        group
                    }
                }
            }
        }
    }

    /// Adds the keys of a later part, which are all different. Returns the group of each.
    fn merge_groups(
        &mut self,
        keys: &[Option<u64>],
        watch: &Watch,
        held: &mut u64,
    ) -> Result<Vec<u32>, Atom> {
        let mut numbers = Vec::with_capacity(keys.len());
        let mut left = keys;
        // Without hashes, or for a few keys, one thread is fastest.
        while let [key, rest @ ..] = left
            && (left.len() < parallel::WORK
                || !matches!(self.lookup, FixedLookup::Hash(_) | FixedLookup::Sharded(_)))
        {
            if numbers.len() % 4096 == 0 {
                watch.check()?;
            }
            numbers.push(match key {
                Some(cell) => self.get_or_insert(*cell, held),
                None => self.get_or_insert_null(),
            });
            left = rest;
        }
        if left.is_empty() {
            return Ok(numbers);
        }
        let seed = distinct_seed();
        let threads = parallel::threads(left.len());
        if !matches!(self.lookup, FixedLookup::Sharded(_)) {
            self.lookup =
                FixedLookup::Sharded((0..FIXED_SHARDS).map(|_| HashTable::new()).collect());
            let places = parallel::each(
                threads,
                self.order.chunks(DISTINCT_TILE).collect(),
                |keys: &[Option<u64>]| {
                    let places = keys.iter().map(|key| match key {
                        Some(cell) => fixed_shard(mix_u64(*cell, seed)) as u8,
                        None => u8::MAX,
                    });
                    Ok(places.collect::<Vec<u8>>())
                },
            )?;
            self.add_to_shards(0, &places.concat(), watch)?;
        }
        let FixedLookup::Sharded(shards) = &self.lookup else {
            return Err(atoms::internal());
        };
        let null = (self.null.unwrap_or(NEW), u8::MAX);
        let known = parallel::each(
            threads,
            left.chunks(DISTINCT_TILE).collect(),
            |keys: &[Option<u64>]| {
                watch.check()?;
                let groups = keys.iter().map(|key| {
                    let Some(cell) = *key else { return null };
                    let hash = mix_u64(cell, seed);
                    let shard = fixed_shard(hash);
                    let known = shards[shard].find(hash, |&(key, _)| key == cell);
                    (known.map_or(NEW, |&(_, group)| group), shard as u8)
                });
                Ok(groups.collect::<Vec<(u32, u8)>>())
            },
        )?;
        // New groups are numbered in the order of the later part.
        let first = self.order.len();
        let mut places = Vec::new();
        for (&key, (group, shard)) in left.iter().zip(known.into_iter().flatten()) {
            if group != NEW {
                numbers.push(group);
                continue;
            }
            places.push(shard);
            match key {
                Some(_) => {
                    numbers.push(self.order.len() as u32);
                    self.order.push(key);
                    *held += GROUP_FIXED as u64;
                }
                None => numbers.push(self.get_or_insert_null()),
            }
        }
        self.add_to_shards(first, &places, watch)?;
        Ok(numbers)
    }

    /// Adds the groups from `first` to the shards in `places`, which have none of their keys.
    fn add_to_shards(&mut self, first: usize, places: &[u8], watch: &Watch) -> Result<(), Atom> {
        let FixedLookup::Sharded(shards) = &mut self.lookup else {
            return Err(atoms::internal());
        };
        let (seed, keys) = (distinct_seed(), &self.order[first..]);
        parallel::each(
            parallel::threads(keys.len()),
            shards.iter_mut().enumerate().collect(),
            |(number, shard): (usize, &mut HashTable<(u64, u32)>)| {
                watch.check()?;
                for (group, (key, &place)) in keys.iter().zip(places).enumerate() {
                    if usize::from(place) == number
                        && let Some(cell) = *key
                    {
                        let group = (first + group) as u32;
                        let hash = |cell| mix_u64(cell, seed);
                        shard.insert_unique(hash(cell), (cell, group), |&(key, _)| hash(key));
                    }
                }
                Ok(())
            },
        )?;
        Ok(())
    }

    #[inline]
    fn get_or_insert_null(&mut self) -> u32 {
        *self.null.get_or_insert_with(|| {
            let group = self.order.len() as u32;
            self.order.push(None);
            group
        })
    }
}

/// Finds the group of a key.
enum Index {
    /// One group for all rows.
    Single,
    Fixed(FixedIndex),
    /// Text, or several keys.
    Bytes(BytesIndex),
}

/// Packed integer accumulator (24 bytes, align 8 — avoids `i128` 16-byte alignment padding).
#[derive(Clone, Copy, Default)]
struct IntAcc {
    lo: u64,
    hi: u64,
    count: u64,
}

impl IntAcc {
    #[inline]
    fn get(self) -> i128 {
        (((self.hi as u128) << 64) | (self.lo as u128)) as i128
    }

    #[inline]
    fn set(&mut self, value: i128) {
        let bits = value as u128;
        self.lo = bits as u64;
        self.hi = (bits >> 64) as u64;
    }

    #[inline]
    fn add(&mut self, value: i128) {
        self.set(self.get() + value);
        self.count += 1;
    }

    #[inline]
    fn add_many(&mut self, sum: i128, count: u64) {
        self.set(self.get() + sum);
        self.count += count;
    }

    #[inline]
    fn merge(&mut self, other: Self) {
        self.set(self.get() + other.get());
        self.count += other.count;
    }
}

/// Packed float accumulator (24 bytes).
#[derive(Clone, Copy, Default)]
struct FloatAcc {
    total: Total,
    count: u64,
}

const _: () = assert!(size_of::<IntAcc>() == 24);
const _: () = assert!(size_of::<FloatAcc>() == 24);

/// 24-byte Small-String-Optimized byte holder for `min`/`max` on text/binary.
/// Stores strings `<= 22` bytes inline with zero heap allocations, and spills longer strings
/// to `Box<[u8]>` with a 7-byte inline comparison prefix so most comparisons never chase the pointer.
#[derive(Clone)]
enum SsoBytes {
    None,
    Inline { len: u8, buf: [u8; 22] },
    Heap { prefix: [u8; 7], data: Box<[u8]> },
}

const _: () = assert!(size_of::<SsoBytes>() == 24);

impl SsoBytes {
    #[inline]
    fn from_slice(bytes: &[u8]) -> Self {
        if bytes.len() <= 22 {
            let mut buf = [0u8; 22];
            buf[..bytes.len()].copy_from_slice(bytes);
            Self::Inline {
                len: bytes.len() as u8,
                buf,
            }
        } else {
            let mut prefix = [0u8; 7];
            prefix.copy_from_slice(&bytes[..7]);
            Self::Heap {
                prefix,
                data: bytes.into(),
            }
        }
    }

    #[inline]
    fn as_slice(&self) -> Option<&[u8]> {
        match self {
            Self::None => None,
            Self::Inline { len, buf } => Some(&buf[..*len as usize]),
            Self::Heap { data, .. } => Some(data),
        }
    }

    #[inline]
    fn heap_bytes(&self) -> i64 {
        match self {
            Self::Heap { data, .. } => data.len() as i64,
            Self::None | Self::Inline { .. } => 0,
        }
    }

    /// Compares `candidate` against `self` (assuming `self` is not `None`), matching
    /// `candidate.cmp(self.as_slice().unwrap())` without dereferencing heap data unless the
    /// 7-byte prefix matches.
    #[inline]
    fn cmp_candidate(&self, candidate: &[u8]) -> Option<Ordering> {
        match self {
            Self::None => None,
            Self::Inline { len, buf } => Some(candidate.cmp(&buf[..*len as usize])),
            Self::Heap { prefix, data } => {
                if candidate.len() < 7 {
                    let ord = candidate.cmp(&prefix[..candidate.len()]);
                    // `data.len() > 22 > candidate.len()`, so an equal prefix means candidate < data.
                    Some(if ord == Ordering::Equal {
                        Ordering::Less
                    } else {
                        ord
                    })
                } else {
                    match candidate[..7].cmp(prefix) {
                        Ordering::Equal => Some(candidate[7..].cmp(&data[7..])),
                        ord => Some(ord),
                    }
                }
            }
        }
    }
}

struct ShardedFixed {
    shards: Box<[HashTable<u64>; DISTINCT_SHARDS]>,
}

impl ShardedFixed {
    fn new() -> Self {
        Self {
            shards: Box::new(std::array::from_fn(|_| HashTable::new())),
        }
    }

    fn len(&self) -> usize {
        self.shards.iter().map(HashTable::len).sum()
    }

    fn merge(&mut self, other: Self, watch: &Watch) -> Result<i64, Atom> {
        let seed = distinct_seed();
        let work: usize = self
            .shards
            .iter()
            .zip(other.shards.iter())
            .map(|(a, b)| a.len().min(b.len()))
            .sum();
        if work < DISTINCT_MERGE_PARALLEL_THRESHOLD {
            let mut held = 0i64;
            for (into, from) in self.shards.iter_mut().zip(*other.shards) {
                held += merge_fixed_shard(into, from, seed, watch)?;
            }
            return Ok(held);
        }
        let threads = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(4)
            .clamp(1, DISTINCT_SHARDS);
        if threads <= 1 {
            let mut held = 0i64;
            for (into, from) in self.shards.iter_mut().zip(*other.shards) {
                held += merge_fixed_shard(into, from, seed, watch)?;
            }
            return Ok(held);
        }
        let mut pairs: Vec<(&mut HashTable<u64>, HashTable<u64>)> =
            self.shards.iter_mut().zip(*other.shards).collect();
        let chunk_size = DISTINCT_SHARDS.div_ceil(threads);
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(threads);
            let mut rest = pairs.split_off(chunk_size.min(pairs.len()));
            while !rest.is_empty() {
                let split_at = chunk_size.min(rest.len());
                let tail = rest.split_off(split_at);
                let chunk = rest;
                rest = tail;
                handles.push(scope.spawn(move || {
                    let mut local_held = 0i64;
                    for (into, from) in chunk {
                        local_held += merge_fixed_shard(into, from, seed, watch)?;
                    }
                    Ok::<i64, Atom>(local_held)
                }));
            }
            let mut total_held = 0i64;
            let mut first_err = None;
            for (into, from) in pairs {
                match merge_fixed_shard(into, from, seed, watch) {
                    Ok(h) => total_held += h,
                    Err(e) => {
                        first_err = Some(e);
                        break;
                    }
                }
            }
            for handle in handles {
                match handle.join() {
                    Ok(Ok(h)) => total_held += h,
                    Ok(Err(e)) => {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                    Err(_) => {
                        if first_err.is_none() {
                            first_err = Some(atoms::internal());
                        }
                    }
                }
            }
            match first_err {
                Some(e) => Err(e),
                None => Ok(total_held),
            }
        })
    }
}

fn merge_fixed_shard(
    into: &mut HashTable<u64>,
    mut other: HashTable<u64>,
    seed: u64,
    watch: &Watch,
) -> Result<i64, Atom> {
    let before = into.len() as i64;
    if other.len() > into.len() {
        std::mem::swap(into, &mut other);
    }
    for (idx, val) in other.into_iter().enumerate() {
        if (idx & 4095) == 0 {
            watch.check()?;
        }
        let h = mix_u64(val, seed);
        if let Entry::Vacant(slot) = into.entry(h, |&x| x == val, |&x| mix_u64(x, seed)) {
            slot.insert(val);
        }
    }
    Ok((into.len() as i64 - before) * DISTINCT_FIXED)
}

enum DistinctFixed {
    Single(ShardedFixed),
    Grouped(Pairs<distinct::Fixed>),
}

struct BytesShard {
    /// The values with their hashes, so that growing the table does not read them.
    table: HashTable<(u64, ArenaRef)>,
    arena: ByteArena,
    bytes_held: i64,
}

impl BytesShard {
    fn new() -> Self {
        Self {
            table: HashTable::new(),
            arena: ByteArena::default(),
            bytes_held: 0,
        }
    }

    #[inline]
    fn insert_with_hash(&mut self, hash: u64, bytes: &[u8]) -> Result<i64, Atom> {
        let arena = &self.arena;
        match self.table.entry(
            hash,
            |&(other, r)| other == hash && arena.get(r) == bytes,
            |&(hash, _)| hash,
        ) {
            Entry::Occupied(_) => Ok(0),
            Entry::Vacant(slot) => {
                let r = self.arena.push(bytes)?;
                slot.insert((hash, r));
                let delta = bytes.len() as i64 + DISTINCT_BYTES;
                self.bytes_held += delta;
                Ok(delta)
            }
        }
    }

    fn merge_from(&mut self, mut other: Self, watch: &Watch) -> Result<i64, Atom> {
        let before = self.bytes_held;
        if other.table.len() > self.table.len() {
            std::mem::swap(self, &mut other);
        }
        for (idx, (hash, r)) in other.table.into_iter().enumerate() {
            if (idx & 4095) == 0 {
                watch.check()?;
            }
            self.insert_with_hash(hash, other.arena.get(r))?;
        }
        Ok(self.bytes_held - before)
    }
}

struct ShardedBytes {
    shards: Box<[BytesShard; DISTINCT_SHARDS]>,
}

impl ShardedBytes {
    fn new() -> Self {
        Self {
            shards: Box::new(std::array::from_fn(|_| BytesShard::new())),
        }
    }

    fn len(&self) -> usize {
        self.shards.iter().map(|s| s.table.len()).sum()
    }

    fn merge(&mut self, other: Self, watch: &Watch) -> Result<i64, Atom> {
        let work: usize = self
            .shards
            .iter()
            .zip(other.shards.iter())
            .map(|(a, b)| a.table.len().min(b.table.len()))
            .sum();
        if work < DISTINCT_MERGE_PARALLEL_THRESHOLD {
            let mut held = 0i64;
            for (into, from) in self.shards.iter_mut().zip(*other.shards) {
                held += into.merge_from(from, watch)?;
            }
            return Ok(held);
        }
        let threads = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(4)
            .clamp(1, DISTINCT_SHARDS);
        if threads <= 1 {
            let mut held = 0i64;
            for (into, from) in self.shards.iter_mut().zip(*other.shards) {
                held += into.merge_from(from, watch)?;
            }
            return Ok(held);
        }
        let mut pairs: Vec<(&mut BytesShard, BytesShard)> =
            self.shards.iter_mut().zip(*other.shards).collect();
        let chunk_size = DISTINCT_SHARDS.div_ceil(threads);
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(threads);
            let mut rest = pairs.split_off(chunk_size.min(pairs.len()));
            while !rest.is_empty() {
                let split_at = chunk_size.min(rest.len());
                let tail = rest.split_off(split_at);
                let chunk = rest;
                rest = tail;
                handles.push(scope.spawn(move || {
                    let mut local_held = 0i64;
                    for (into, from) in chunk {
                        local_held += into.merge_from(from, watch)?;
                    }
                    Ok::<i64, Atom>(local_held)
                }));
            }
            let mut total_held = 0i64;
            let mut first_err = None;
            for (into, from) in pairs {
                match into.merge_from(from, watch) {
                    Ok(h) => total_held += h,
                    Err(e) => {
                        first_err = Some(e);
                        break;
                    }
                }
            }
            for handle in handles {
                match handle.join() {
                    Ok(Ok(h)) => total_held += h,
                    Ok(Err(e)) => {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                    Err(_) => {
                        if first_err.is_none() {
                            first_err = Some(atoms::internal());
                        }
                    }
                }
            }
            match first_err {
                Some(e) => Err(e),
                None => Ok(total_held),
            }
        })
    }
}

enum DistinctBytes {
    Single(ShardedBytes),
    Grouped(Pairs<distinct::Bytes>),
}

impl DistinctBytes {
    fn new(single: bool) -> Self {
        if single {
            Self::Single(ShardedBytes::new())
        } else {
            Self::Grouped(Pairs::new())
        }
    }

    #[inline]
    fn insert_single(&mut self, bytes: &[u8]) -> Result<i64, Atom> {
        let Self::Single(sharded) = self else {
            return Err(atoms::internal());
        };
        let hasher = distinct_bytes_hasher();
        let hash = hash_bytes(hasher, bytes);
        sharded.shards[distinct_shard(hash)].insert_with_hash(hash, bytes)
    }
}

/// What an aggregate has seen so far, by group.
enum State {
    Count(Vec<u64>),
    Integers(Vec<IntAcc>),
    Floats(Vec<FloatAcc>),
    Decimals(Vec<i256>, Vec<u64>),
    Fixed(Vec<Option<u64>>),
    Wide(Vec<Option<[u8; WIDE]>>),
    Bytes(Vec<SsoBytes>),
    /// First or last values.
    Picked(Picked),
    DistinctFixed(DistinctFixed),
    DistinctBytes(DistinctBytes),
    /// Every number, which exact quantiles need.
    Samples(Vec<Vec<f64>>),
    /// Shares sample vectors with the owner aggregate at `usize`.
    SharedSamples(usize),
    Moments(Vec<Moments>),
}

/// A sum of floats with what rounding has lost from it, by Knuth's exact addition. The order of the
/// values, and how files divide them, then hardly matters.
#[derive(Clone, Copy, Default)]
struct Total {
    sum: f64,
    lost: f64,
}

impl Total {
    #[inline]
    fn add(&mut self, value: f64) {
        // Without a branch on which is larger, which would be mispredicted half of the time.
        let sum = self.sum + value;
        let added = sum - self.sum;
        self.lost += (self.sum - (sum - added)) + (value - added);
        self.sum = sum;
    }

    #[inline]
    fn merge(&mut self, other: Self) {
        self.add(other.sum);
        self.lost += other.lost;
    }

    #[inline]
    fn value(self) -> f64 {
        // Nothing can be said about what an infinite sum has lost.
        if self.sum.is_finite() && self.lost.is_finite() {
            self.sum + self.lost
        } else {
            self.sum
        }
    }
}

/// 4-way lane-parallel Knuth 2Sum over a slice of floats (NaNs skipped).
fn sum_floats_single<T: Copy>(
    acc: &mut FloatAcc,
    values: &[T],
    valid: &Mask,
    widen: impl Fn(T) -> f64,
) {
    let mut lanes = [Total::default(); 4];
    let mut count = 0u64;
    match valid.bit_buffer() {
        AllOr::All => {
            let (chunks, tail) = values.as_chunks::<4>();
            for chunk in chunks {
                let v0 = widen(chunk[0]);
                let v1 = widen(chunk[1]);
                let v2 = widen(chunk[2]);
                let v3 = widen(chunk[3]);
                if !v0.is_nan() && !v1.is_nan() && !v2.is_nan() && !v3.is_nan() {
                    lanes[0].add(v0);
                    lanes[1].add(v1);
                    lanes[2].add(v2);
                    lanes[3].add(v3);
                    count += 4;
                } else {
                    for (i, v) in [v0, v1, v2, v3].into_iter().enumerate() {
                        if !v.is_nan() {
                            lanes[i].add(v);
                            count += 1;
                        }
                    }
                }
            }
            for &raw in tail {
                let v = widen(raw);
                if !v.is_nan() {
                    lanes[0].add(v);
                    count += 1;
                }
            }
        }
        AllOr::None => return,
        AllOr::Some(bits) => {
            for i in bits.set_indices() {
                let v = widen(values[i]);
                if !v.is_nan() {
                    lanes[i & 3].add(v);
                    count += 1;
                }
            }
        }
    }
    for lane in lanes {
        acc.total.merge(lane);
    }
    acc.count += count;
}

/// Count, mean and sum of squared distances from the mean, by Welford's / Chan's method.
#[derive(Clone, Copy, Default)]
struct Moments {
    count: u64,
    mean: f64,
    squares: f64,
}

impl Moments {
    #[inline]
    fn add(&mut self, value: f64) {
        self.count += 1;
        let distance = value - self.mean;
        self.mean += distance / self.count as f64;
        self.squares += distance * (value - self.mean);
    }

    #[inline]
    fn merge(&mut self, other: Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other;
            return;
        }
        let count = self.count + other.count;
        let distance = other.mean - self.mean;
        let share = other.count as f64 / count as f64;
        self.squares += other.squares + distance * distance * self.count as f64 * share;
        self.mean += distance * share;
        self.count = count;
    }

    /// The variance of a sample, which needs two values.
    #[inline]
    fn variance(self) -> Option<f64> {
        (self.count > 1).then(|| self.squares / (self.count - 1) as f64)
    }
}

/// Tiled two-pass Chan's algorithm over a slice of non-NaN floats (0 divisions in inner loop).
fn moments_add_tile_non_nan(acc: &mut Moments, tile: &[f64]) {
    let n = tile.len() as u64;
    if n == 0 {
        return;
    }
    // Pass 1: 4-way compensated sum to compute tile mean once.
    let mut lanes = [Total::default(); 4];
    let (chunks, tail) = tile.as_chunks::<4>();
    for chunk in chunks {
        lanes[0].add(chunk[0]);
        lanes[1].add(chunk[1]);
        lanes[2].add(chunk[2]);
        lanes[3].add(chunk[3]);
    }
    for &v in tail {
        lanes[0].add(v);
    }
    let mut total = lanes[0];
    total.merge(lanes[1]);
    total.merge(lanes[2]);
    total.merge(lanes[3]);
    let sum = total.value();
    if !sum.is_finite() {
        // Fall back to element-wise Welford on Inf / near-MAX overflow for exact edge-case fidelity.
        for &v in tile {
            acc.add(v);
        }
        return;
    }
    let mean = sum / n as f64;
    // Pass 2: compensated M2 with 0 divisions in the inner loop.
    let mut m2 = [0.0f64; 4];
    let mut corr = [0.0f64; 4];
    for chunk in chunks {
        let d0 = chunk[0] - mean;
        let d1 = chunk[1] - mean;
        let d2 = chunk[2] - mean;
        let d3 = chunk[3] - mean;
        m2[0] += d0 * d0;
        m2[1] += d1 * d1;
        m2[2] += d2 * d2;
        m2[3] += d3 * d3;
        corr[0] += d0;
        corr[1] += d1;
        corr[2] += d2;
        corr[3] += d3;
    }
    for &v in tail {
        let d = v - mean;
        m2[0] += d * d;
        corr[0] += d;
    }
    let m2_sum = (m2[0] + m2[1]) + (m2[2] + m2[3]);
    let corr_sum = (corr[0] + corr[1]) + (corr[2] + corr[3]);
    let squares = if m2_sum.is_finite() && corr_sum.is_finite() {
        let adjusted = m2_sum - (corr_sum * corr_sum) / n as f64;
        if adjusted < 0.0 { 0.0 } else { adjusted }
    } else {
        m2_sum
    };
    acc.merge(Moments {
        count: n,
        mean,
        squares,
    });
}

/// Tiled two-pass Chan's algorithm directly over `&[f64]` with `valid.all_true()`.
fn moments_add_f64_all_valid(acc: &mut Moments, values: &[f64]) {
    let mut scratch = [0.0f64; MOMENTS_TILE];
    for chunk in values.chunks(MOMENTS_TILE) {
        if chunk.iter().all(|v| !v.is_nan()) {
            moments_add_tile_non_nan(acc, chunk);
        } else {
            let mut n = 0;
            for &v in chunk {
                if !v.is_nan() {
                    scratch[n] = v;
                    n += 1;
                }
            }
            moments_add_tile_non_nan(acc, &scratch[..n]);
        }
    }
}

/// Tiled two-pass Chan's algorithm over any numeric slice converted to `f64`.
fn moments_add_single_converted<T: Copy>(
    acc: &mut Moments,
    values: &[T],
    valid: &Mask,
    to_f64: impl Fn(T) -> f64,
    may_have_nan: bool,
) {
    let mut scratch = [0.0f64; MOMENTS_TILE];
    let mut n = 0usize;
    match valid.bit_buffer() {
        AllOr::All => {
            for &raw in values {
                let v = to_f64(raw);
                if !may_have_nan || !v.is_nan() {
                    scratch[n] = v;
                    n += 1;
                    if n == MOMENTS_TILE {
                        moments_add_tile_non_nan(acc, &scratch);
                        n = 0;
                    }
                }
            }
        }
        AllOr::None => return,
        AllOr::Some(bits) => {
            for i in bits.set_indices() {
                let v = to_f64(values[i]);
                if !may_have_nan || !v.is_nan() {
                    scratch[n] = v;
                    n += 1;
                    if n == MOMENTS_TILE {
                        moments_add_tile_non_nan(acc, &scratch);
                        n = 0;
                    }
                }
            }
        }
    }
    if n > 0 {
        moments_add_tile_non_nan(acc, &scratch[..n]);
    }
}

#[inline]
fn cmp_f64(a: &f64, b: &f64) -> Ordering {
    a.partial_cmp(b).unwrap_or(Ordering::Equal)
}

/// The value below which a share of the samples lies, between the two nearest ones.
fn quantile(samples: &mut [f64], share: f64) -> Option<f64> {
    let last = samples.len().checked_sub(1)?;
    let position = share * last as f64;
    let below = (position.floor() as usize).min(last);
    let (_, low, above) = samples.select_nth_unstable_by(below, cmp_f64);
    let low = *low;
    let part = position - below as f64;
    if part == 0.0 {
        return Some(low);
    }
    let high = above.iter().copied().min_by(cmp_f64).unwrap_or(low);
    Some(if low == high {
        low
    } else {
        low + (high - low) * part
    })
}

/// Computes multiple quantiles on one `samples` slice by processing sorted shares on shrinking
/// sub-slices. `sorted_shares` must be sorted ascending by `share` and hold `(slot_index, share)`.
fn quantiles_multi(samples: &mut [f64], sorted_shares: &[(usize, f64)], out: &mut [Option<f64>]) {
    let Some(last) = samples.len().checked_sub(1) else {
        for &(slot, _) in sorted_shares {
            out[slot] = None;
        }
        return;
    };
    let mut start = 0usize;
    let mut prev: Option<(usize, f64, Option<f64>)> = None;
    for &(slot, share) in sorted_shares {
        let position = share * last as f64;
        let below = (position.floor() as usize).min(last);
        let part = position - below as f64;
        if let Some((prev_below, low, mut cached_high)) = prev
            && prev_below == below
        {
            if part == 0.0 {
                out[slot] = Some(low);
            } else {
                let high = cached_high.unwrap_or_else(|| {
                    let h = samples[below + 1..]
                        .iter()
                        .copied()
                        .min_by(cmp_f64)
                        .unwrap_or(low);
                    cached_high = Some(h);
                    h
                });
                prev = Some((below, low, cached_high));
                out[slot] = Some(if low == high {
                    low
                } else {
                    low + (high - low) * part
                });
            }
            continue;
        }
        let (_, low_ref, above) = samples[start..].select_nth_unstable_by(below - start, cmp_f64);
        let low = *low_ref;
        let cached_high = if part == 0.0 {
            None
        } else {
            Some(above.iter().copied().min_by(cmp_f64).unwrap_or(low))
        };
        start = below + 1;
        prev = Some((below, low, cached_high));
        out[slot] = Some(match cached_high {
            None => low,
            Some(high) => {
                if low == high {
                    low
                } else {
                    low + (high - low) * part
                }
            }
        });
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
    fn new(operation: Atom, dtype: Option<&DType>, single: bool) -> Result<Self, Atom> {
        let unsupported = Err(atoms::unsupported_operation());
        if operation == atoms::count() || operation == atoms::null_count() {
            return Ok(Self::Count(Vec::new()));
        }
        let Some(dtype) = dtype else {
            return unsupported;
        };
        if operation == atoms::first() || operation == atoms::last() {
            return Ok(Self::Picked(Picked::default()));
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
                DType::Bool(_) | DType::Primitive(..) => Ok(Self::DistinctFixed(if single {
                    DistinctFixed::Single(ShardedFixed::new())
                } else {
                    DistinctFixed::Grouped(Pairs::new())
                })),
                DType::Extension(ext) if matches!(ext.storage_dtype(), DType::Primitive(..)) => {
                    Ok(Self::DistinctFixed(if single {
                        DistinctFixed::Single(ShardedFixed::new())
                    } else {
                        DistinctFixed::Grouped(Pairs::new())
                    }))
                }
                DType::Decimal(..) | DType::Utf8(_) | DType::Binary(_) => {
                    Ok(Self::DistinctBytes(DistinctBytes::new(single)))
                }
                DType::Extension(ext) if convert::is_uuid(ext) => {
                    Ok(Self::DistinctBytes(DistinctBytes::new(single)))
                }
                _ => unsupported,
            };
        }
        let adds = operation == atoms::sum() || operation == atoms::mean();
        if !adds && operation != atoms::min() && operation != atoms::max() {
            return unsupported;
        }
        match dtype {
            DType::Primitive(ptype, _) if adds && ptype.is_float() => Ok(Self::Floats(Vec::new())),
            DType::Primitive(..) | DType::Bool(_) if adds => Ok(Self::Integers(Vec::new())),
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

    /// Bytes that every group takes, whatever its values.
    fn width(&self) -> usize {
        match self {
            Self::Count(_) => size_of::<u64>(),
            Self::Integers(_) => size_of::<IntAcc>(),
            Self::Floats(_) => size_of::<FloatAcc>(),
            Self::Decimals(..) => size_of::<(i256, u64)>(),
            Self::Fixed(_) => size_of::<Option<u64>>(),
            Self::Wide(_) => size_of::<Option<[u8; WIDE]>>(),
            Self::Bytes(_) => size_of::<SsoBytes>(),
            Self::Picked(_) => size_of::<Place>(),
            Self::DistinctFixed(_) | Self::DistinctBytes(_) => size_of::<u64>(),
            Self::Samples(_) => size_of::<Vec<f64>>(),
            Self::SharedSamples(_) => 0,
            Self::Moments(_) => size_of::<Moments>(),
        }
    }

    fn resize(&mut self, groups: usize) {
        match self {
            Self::Count(counts) => counts.resize(groups, 0),
            Self::Integers(accs) => accs.resize(groups, IntAcc::default()),
            Self::Floats(accs) => accs.resize(groups, FloatAcc::default()),
            Self::Decimals(sums, counts) => {
                sums.resize(groups, i256::ZERO);
                counts.resize(groups, 0);
            }
            Self::Fixed(best) => best.resize(groups, None),
            Self::Wide(best) => best.resize(groups, None),
            Self::Bytes(best) => best.resize(groups, SsoBytes::None),
            Self::Picked(picked) => picked.places.resize(groups, NOWHERE),
            Self::DistinctFixed(DistinctFixed::Single(_))
            | Self::DistinctBytes(DistinctBytes::Single(_))
            | Self::SharedSamples(_) => {}
            Self::DistinctFixed(DistinctFixed::Grouped(pairs)) => pairs.resize(groups),
            Self::DistinctBytes(DistinctBytes::Grouped(pairs)) => pairs.resize(groups),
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

#[inline]
fn better(maximum: bool, order: Ordering) -> bool {
    order
        == if maximum {
            Ordering::Greater
        } else {
            Ordering::Less
        }
}

#[inline]
fn each_valid(valid: &Mask, groups: &[u32], mut visit: impl FnMut(usize, usize)) {
    match valid.bit_buffer() {
        AllOr::All => {
            for (row, &group) in groups.iter().enumerate() {
                visit(row, group as usize);
            }
        }
        AllOr::None => {}
        AllOr::Some(bits) => {
            for row in bits.set_indices() {
                visit(row, groups[row] as usize);
            }
        }
    }
}

#[inline]
fn each_valid_row(valid: &Mask, rows: usize, mut visit: impl FnMut(usize)) {
    match valid.bit_buffer() {
        AllOr::All => {
            for row in 0..rows {
                visit(row);
            }
        }
        AllOr::None => {}
        AllOr::Some(bits) => {
            for row in bits.set_indices() {
                visit(row);
            }
        }
    }
}

#[allow(clippy::unnecessary_cast)]
fn update_integers_single(acc: &mut IntAcc, cells: &Cells, valid: &Mask) -> Result<(), Atom> {
    match cells {
        Cells::Bool(bits) => match valid.bit_buffer() {
            AllOr::All => acc.add_many(bits.true_count() as i128, bits.len() as u64),
            AllOr::None => {}
            AllOr::Some(vbits) => {
                let mut sum = 0u64;
                for i in vbits.set_indices() {
                    sum += u64::from(bits.value(i));
                }
                acc.add_many(sum as i128, vbits.true_count() as u64);
            }
        },
        Cells::Primitive(prim) => {
            let ptype = prim.ptype();
            match valid.bit_buffer() {
                AllOr::None => {}
                AllOr::All => {
                    let len = prim.len() as u64;
                    let sum: i128 = match ptype {
                        PType::I8 => prim
                            .as_slice::<i8>()
                            .chunks(4096)
                            .map(|c| c.iter().map(|&v| i64::from(v)).sum::<i64>() as i128)
                            .sum(),
                        PType::I16 => prim
                            .as_slice::<i16>()
                            .chunks(4096)
                            .map(|c| c.iter().map(|&v| i64::from(v)).sum::<i64>() as i128)
                            .sum(),
                        PType::I32 => prim
                            .as_slice::<i32>()
                            .chunks(4096)
                            .map(|c| c.iter().map(|&v| i64::from(v)).sum::<i64>() as i128)
                            .sum(),
                        PType::I64 => prim.as_slice::<i64>().iter().map(|&v| i128::from(v)).sum(),
                        PType::U8 => prim
                            .as_slice::<u8>()
                            .chunks(4096)
                            .map(|c| c.iter().map(|&v| u64::from(v)).sum::<u64>() as i128)
                            .sum(),
                        PType::U16 => prim
                            .as_slice::<u16>()
                            .chunks(4096)
                            .map(|c| c.iter().map(|&v| u64::from(v)).sum::<u64>() as i128)
                            .sum(),
                        PType::U32 => prim
                            .as_slice::<u32>()
                            .chunks(4096)
                            .map(|c| c.iter().map(|&v| u64::from(v)).sum::<u64>() as i128)
                            .sum(),
                        PType::U64 => prim.as_slice::<u64>().iter().map(|&v| i128::from(v)).sum(),
                        _ => return Err(atoms::internal()),
                    };
                    acc.add_many(sum, len);
                }
                AllOr::Some(vbits) => {
                    let count = vbits.true_count() as u64;
                    let sum: i128 = match_each_integer_ptype!(ptype, |T| {
                        let slice = prim.as_slice::<T>();
                        vbits.set_indices().map(|i| i128::from(slice[i])).sum()
                    });
                    acc.add_many(sum, count);
                }
            }
        }
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

#[allow(clippy::unnecessary_cast)]
fn update_integers_grouped(
    accs: &mut [IntAcc],
    cells: &Cells,
    valid: &Mask,
    groups: &[u32],
) -> Result<(), Atom> {
    match cells {
        Cells::Bool(bits) => {
            each_valid(valid, groups, |row, group| {
                accs[group].add(i128::from(bits.value(row)));
            });
        }
        Cells::Primitive(prim) => {
            match_each_integer_ptype!(prim.ptype(), |T| {
                let slice = prim.as_slice::<T>();
                each_valid(valid, groups, |row, group| {
                    accs[group].add(i128::from(slice[row]));
                });
            });
        }
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

fn update_floats_single(acc: &mut FloatAcc, cells: &Cells, valid: &Mask) -> Result<(), Atom> {
    let Cells::Primitive(prim) = cells else {
        return Err(atoms::internal());
    };
    match prim.ptype() {
        PType::F64 => sum_floats_single(acc, prim.as_slice::<f64>(), valid, |v| v),
        PType::F32 => sum_floats_single(acc, prim.as_slice::<f32>(), valid, f64::from),
        PType::F16 => sum_floats_single(acc, prim.as_slice::<f16>(), valid, |v| v.to_f64()),
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

fn update_floats_grouped(
    accs: &mut [FloatAcc],
    cells: &Cells,
    valid: &Mask,
    groups: &[u32],
) -> Result<(), Atom> {
    let Cells::Primitive(prim) = cells else {
        return Err(atoms::internal());
    };
    match prim.ptype() {
        PType::F64 => {
            let slice = prim.as_slice::<f64>();
            each_valid(valid, groups, |row, group| {
                let v = slice[row];
                if !v.is_nan() {
                    accs[group].total.add(v);
                    accs[group].count += 1;
                }
            });
        }
        PType::F32 => {
            let slice = prim.as_slice::<f32>();
            each_valid(valid, groups, |row, group| {
                let v = f64::from(slice[row]);
                if !v.is_nan() {
                    accs[group].total.add(v);
                    accs[group].count += 1;
                }
            });
        }
        PType::F16 => {
            let slice = prim.as_slice::<f16>();
            each_valid(valid, groups, |row, group| {
                let v = slice[row].to_f64();
                if !v.is_nan() {
                    accs[group].total.add(v);
                    accs[group].count += 1;
                }
            });
        }
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

#[allow(clippy::unnecessary_cast)]
fn update_fixed_extreme(
    best: &mut [Option<u64>],
    cells: &Cells,
    valid: &Mask,
    groups: Option<&[u32]>,
    rows: usize,
    maximum: bool,
) -> Result<(), Atom> {
    macro_rules! apply_slice {
        ($get:expr) => {
            match groups {
                None => {
                    let mut cur = best[0];
                    each_valid_row(valid, rows, |row| {
                        if let Some(cell) = $get(row)
                            && cur.is_none_or(|known| better(maximum, cell.cmp(&known)))
                        {
                            cur = Some(cell);
                        }
                    });
                    best[0] = cur;
                }
                Some(groups) => {
                    each_valid(valid, groups, |row, group| {
                        if let Some(cell) = $get(row)
                            && best[group].is_none_or(|known| better(maximum, cell.cmp(&known)))
                        {
                            best[group] = Some(cell);
                        }
                    });
                }
            }
        };
    }
    match cells {
        Cells::Bool(bits) => apply_slice!(|row| Some(u64::from(bits.value(row)))),
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice: &[f64] = prim.as_slice::<f64>();
                apply_slice!(|row: usize| {
                    let v = slice[row];
                    (!v.is_nan()).then(|| from_float(v))
                });
            }
            PType::F32 => {
                let slice: &[f32] = prim.as_slice::<f32>();
                apply_slice!(|row: usize| {
                    let v = slice[row];
                    (!v.is_nan()).then(|| from_float(f64::from(v)))
                });
            }
            PType::F16 => {
                let slice: &[f16] = prim.as_slice::<f16>();
                apply_slice!(|row: usize| {
                    let v = slice[row];
                    (!v.is_nan()).then(|| from_float(v.to_f64()))
                });
            }
            ptype if ptype.is_unsigned_int() => {
                match_each_unsigned_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    apply_slice!(|row| Some(slice[row] as u64));
                });
            }
            ptype => {
                match_each_signed_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    apply_slice!(|row| Some(from_signed(slice[row] as i64)));
                });
            }
        },
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

#[allow(clippy::unnecessary_cast)]
fn update_distinct_fixed(
    sharded: &mut ShardedFixed,
    cells: &Cells,
    valid: &Mask,
    rows: usize,
) -> Result<i64, Atom> {
    let mut held = 0i64;
    macro_rules! feed {
        ($encode:expr) => {{
            let seed = distinct_seed();
            each_valid_row(valid, rows, |row| {
                let k = $encode(row);
                let h = mix_u64(k, seed);
                let shard = &mut sharded.shards[distinct_shard(h)];
                if let Entry::Vacant(slot) = shard.entry(h, |&x| x == k, |&x| mix_u64(x, seed)) {
                    slot.insert(k);
                    held += DISTINCT_FIXED;
                }
            });
        }};
    }
    match cells {
        Cells::Bool(bits) => feed!(|row| u64::from(bits.value(row))),
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = prim.as_slice::<f64>();
                feed!(|row| from_float(slice[row]));
            }
            PType::F32 => {
                let slice = prim.as_slice::<f32>();
                feed!(|row| from_float(f64::from(slice[row])));
            }
            PType::F16 => {
                let slice: &[f16] = prim.as_slice::<f16>();
                feed!(|row: usize| from_float(slice[row].to_f64()));
            }
            ptype if ptype.is_unsigned_int() => {
                match_each_unsigned_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    feed!(|row| slice[row] as u64);
                });
            }
            ptype => {
                match_each_signed_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    feed!(|row| from_signed(slice[row] as i64));
                });
            }
        },
        _ => return Err(atoms::internal()),
    }
    Ok(held)
}

#[allow(clippy::too_many_arguments)]
fn flush_fixed_buckets(
    buckets: &mut [Vec<(u64, u64)>; DISTINCT_SHARDS],
    shards: &[Mutex<HashTable<u64>>; DISTINCT_SHARDS],
    seed: u64,
    batch_id: usize,
    watch: &Watch,
    shared_held: &AtomicI64,
    max_bytes: u64,
    failed: &AtomicBool,
) -> Result<(), Atom> {
    let max_bytes_i64 = max_bytes.min(i64::MAX as u64) as i64;
    for i in 0..DISTINCT_SHARDS {
        watch.check()?;
        if failed.load(AtomicOrdering::Relaxed) {
            return Ok(());
        }
        let s = (batch_id + i) & (DISTINCT_SHARDS - 1);
        let bucket = &mut buckets[s];
        if bucket.is_empty() {
            continue;
        }
        let base_held = shared_held.load(AtomicOrdering::Relaxed);
        let added = {
            let mut table = shards[s].lock().unwrap_or_else(PoisonError::into_inner);
            let mut delta = 0i64;
            for &(h, k) in bucket.iter() {
                if let Entry::Vacant(slot) = table.entry(h, |&x| x == k, |&x| mix_u64(x, seed)) {
                    slot.insert(k);
                    delta += DISTINCT_FIXED;
                    if base_held.saturating_add(delta) > max_bytes_i64 {
                        failed.store(true, AtomicOrdering::Relaxed);
                        return Err(atoms::resource_limit());
                    }
                }
            }
            delta
        };
        bucket.clear();
        if added > 0 {
            let total = shared_held.fetch_add(added, AtomicOrdering::Relaxed) + added;
            if total < 0 || (total as u64) > max_bytes {
                failed.store(true, AtomicOrdering::Relaxed);
                return Err(atoms::resource_limit());
            }
        }
    }
    Ok(())
}

#[allow(clippy::unnecessary_cast, clippy::too_many_arguments)]
fn update_sharded_fixed_parallel(
    shards: &[Mutex<HashTable<u64>>; DISTINCT_SHARDS],
    cells: &Cells,
    valid: &Mask,
    rows: usize,
    batch_id: usize,
    watch: &Watch,
    shared_held: &AtomicI64,
    max_bytes: u64,
    failed: &AtomicBool,
) -> Result<(), Atom> {
    if rows == 0 || matches!(valid.bit_buffer(), AllOr::None) {
        return Ok(());
    }
    let seed = distinct_seed();
    let cap = (rows.min(DISTINCT_TILE) / DISTINCT_SHARDS) + 64;
    let mut buckets: [Vec<(u64, u64)>; DISTINCT_SHARDS] =
        std::array::from_fn(|_| Vec::with_capacity(cap));

    macro_rules! scatter_and_flush {
        ($encode:expr) => {
            match valid.bit_buffer() {
                AllOr::None => return Ok(()),
                AllOr::All => {
                    for tile_start in (0..rows).step_by(DISTINCT_TILE) {
                        watch.check()?;
                        if failed.load(AtomicOrdering::Relaxed) {
                            return Ok(());
                        }
                        let tile_end = (tile_start + DISTINCT_TILE).min(rows);
                        for row in tile_start..tile_end {
                            let k = $encode(row);
                            let h = mix_u64(k, seed);
                            buckets[distinct_shard(h)].push((h, k));
                        }
                        flush_fixed_buckets(
                            &mut buckets,
                            shards,
                            seed,
                            batch_id,
                            watch,
                            shared_held,
                            max_bytes,
                            failed,
                        )?;
                    }
                }
                AllOr::Some(bits) => {
                    let mut count = 0usize;
                    for row in bits.set_indices() {
                        let k = $encode(row);
                        let h = mix_u64(k, seed);
                        buckets[distinct_shard(h)].push((h, k));
                        count += 1;
                        if count == DISTINCT_TILE {
                            flush_fixed_buckets(
                                &mut buckets,
                                shards,
                                seed,
                                batch_id,
                                watch,
                                shared_held,
                                max_bytes,
                                failed,
                            )?;
                            count = 0;
                            if failed.load(AtomicOrdering::Relaxed) {
                                return Ok(());
                            }
                        }
                    }
                    if count > 0 {
                        flush_fixed_buckets(
                            &mut buckets,
                            shards,
                            seed,
                            batch_id,
                            watch,
                            shared_held,
                            max_bytes,
                            failed,
                        )?;
                    }
                }
            }
        };
    }

    match cells {
        Cells::Bool(bits) => scatter_and_flush!(|row| u64::from(bits.value(row))),
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = &prim.as_slice::<f64>()[..rows];
                scatter_and_flush!(|row| from_float(slice[row]));
            }
            PType::F32 => {
                let slice = &prim.as_slice::<f32>()[..rows];
                scatter_and_flush!(|row| from_float(f64::from(slice[row])));
            }
            PType::F16 => {
                let slice = &prim.as_slice::<f16>()[..rows];
                scatter_and_flush!(|row: usize| from_float(slice[row].to_f64()));
            }
            ptype if ptype.is_unsigned_int() => {
                match_each_unsigned_integer_ptype!(ptype, |T| {
                    let slice = &prim.as_slice::<T>()[..rows];
                    scatter_and_flush!(|row| slice[row] as u64);
                });
            }
            ptype => {
                match_each_signed_integer_ptype!(ptype, |T| {
                    let slice = &prim.as_slice::<T>()[..rows];
                    scatter_and_flush!(|row| from_signed(slice[row] as i64));
                });
            }
        },
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn flush_bytes_buckets<B: AsRef<[u8]>>(
    buckets: &mut [Vec<(u64, usize)>; DISTINCT_SHARDS],
    shards: &[Mutex<BytesShard>; DISTINCT_SHARDS],
    batch_id: usize,
    watch: &Watch,
    shared_held: &AtomicI64,
    max_bytes: u64,
    failed: &AtomicBool,
    get_bytes: impl Fn(usize) -> B,
) -> Result<(), Atom> {
    let max_bytes_i64 = max_bytes.min(i64::MAX as u64) as i64;
    for i in 0..DISTINCT_SHARDS {
        watch.check()?;
        if failed.load(AtomicOrdering::Relaxed) {
            return Ok(());
        }
        let s = (batch_id + i) & (DISTINCT_SHARDS - 1);
        let bucket = &mut buckets[s];
        if bucket.is_empty() {
            continue;
        }
        let base_held = shared_held.load(AtomicOrdering::Relaxed);
        let added = {
            let mut shard = shards[s].lock().unwrap_or_else(PoisonError::into_inner);
            let mut delta = 0i64;
            for &(h, row) in bucket.iter() {
                let bytes = get_bytes(row);
                let d = match shard.insert_with_hash(h, bytes.as_ref()) {
                    Ok(d) => d,
                    Err(e) => {
                        failed.store(true, AtomicOrdering::Relaxed);
                        return Err(e);
                    }
                };
                if d > 0 {
                    delta += d;
                    if base_held.saturating_add(delta) > max_bytes_i64 {
                        failed.store(true, AtomicOrdering::Relaxed);
                        return Err(atoms::resource_limit());
                    }
                }
            }
            delta
        };
        bucket.clear();
        if added > 0 {
            let total = shared_held.fetch_add(added, AtomicOrdering::Relaxed) + added;
            if total < 0 || (total as u64) > max_bytes {
                failed.store(true, AtomicOrdering::Relaxed);
                return Err(atoms::resource_limit());
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn update_sharded_bytes_parallel(
    shards: &[Mutex<BytesShard>; DISTINCT_SHARDS],
    cells: &Cells,
    valid: &Mask,
    rows: usize,
    batch_id: usize,
    watch: &Watch,
    shared_held: &AtomicI64,
    max_bytes: u64,
    failed: &AtomicBool,
) -> Result<(), Atom> {
    if rows == 0 || matches!(valid.bit_buffer(), AllOr::None) {
        return Ok(());
    }
    let hasher = distinct_bytes_hasher();
    let cap = (rows.min(DISTINCT_TILE) / DISTINCT_SHARDS) + 64;
    let mut buckets: [Vec<(u64, usize)>; DISTINCT_SHARDS] =
        std::array::from_fn(|_| Vec::with_capacity(cap));

    macro_rules! scatter_and_flush {
        ($get:expr) => {{
            let get = $get;
            match valid.bit_buffer() {
                AllOr::None => return Ok(()),
                AllOr::All => {
                    for tile_start in (0..rows).step_by(DISTINCT_TILE) {
                        watch.check()?;
                        if failed.load(AtomicOrdering::Relaxed) {
                            return Ok(());
                        }
                        let tile_end = (tile_start + DISTINCT_TILE).min(rows);
                        for row in tile_start..tile_end {
                            let bytes = get(row);
                            let h = hash_bytes(hasher, bytes.as_ref());
                            buckets[distinct_shard(h)].push((h, row));
                        }
                        flush_bytes_buckets(
                            &mut buckets,
                            shards,
                            batch_id,
                            watch,
                            shared_held,
                            max_bytes,
                            failed,
                            &get,
                        )?;
                    }
                }
                AllOr::Some(bits) => {
                    let mut count = 0usize;
                    for row in bits.set_indices() {
                        let bytes = get(row);
                        let h = hash_bytes(hasher, bytes.as_ref());
                        buckets[distinct_shard(h)].push((h, row));
                        count += 1;
                        if count == DISTINCT_TILE {
                            flush_bytes_buckets(
                                &mut buckets,
                                shards,
                                batch_id,
                                watch,
                                shared_held,
                                max_bytes,
                                failed,
                                &get,
                            )?;
                            count = 0;
                            if failed.load(AtomicOrdering::Relaxed) {
                                return Ok(());
                            }
                        }
                    }
                    if count > 0 {
                        flush_bytes_buckets(
                            &mut buckets,
                            shards,
                            batch_id,
                            watch,
                            shared_held,
                            max_bytes,
                            failed,
                            &get,
                        )?;
                    }
                }
            }
        }};
    }

    match cells {
        Cells::Bytes(strings) => scatter_and_flush!(|row: usize| strings.get(row)),
        Cells::Uuid(bytes) => {
            let raw = bytes.as_slice::<u8>();
            scatter_and_flush!(|row: usize| &raw[row * 16..row * 16 + 16]);
        }
        Cells::Decimal(dec) => {
            match_each_decimal_value_type!(dec.values_type(), |T| {
                let buf = dec.buffer::<T>();
                let slice = buf.as_slice();
                scatter_and_flush!(|row: usize| {
                    let wide = DecimalValue::from(slice[row])
                        .cast::<vortex::dtype::i256>()
                        .map(i256::from)
                        .unwrap_or(i256::ZERO);
                    from_decimal(wide)
                });
            });
        }
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

#[allow(clippy::unnecessary_cast)]
fn update_samples_single(
    target: &mut Vec<f64>,
    cells: &Cells,
    valid: &Mask,
    dtype: &DType,
) -> Result<i64, Atom> {
    let before = target.len();
    match cells {
        Cells::Bool(bits) => match valid.bit_buffer() {
            AllOr::All => {
                target.reserve(bits.len());
                target.extend(bits.iter().map(|b| f64::from(u8::from(b))));
            }
            AllOr::None => {}
            AllOr::Some(vbits) => {
                target.reserve(vbits.true_count());
                target.extend(
                    vbits
                        .set_indices()
                        .map(|i| f64::from(u8::from(bits.value(i)))),
                );
            }
        },
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = prim.as_slice::<f64>();
                match valid.bit_buffer() {
                    AllOr::All => {
                        target.reserve(slice.len());
                        for chunk in slice.chunks(256) {
                            if chunk.iter().all(|v| !v.is_nan()) {
                                target.extend_from_slice(chunk);
                            } else {
                                target.extend(chunk.iter().copied().filter(|v| !v.is_nan()));
                            }
                        }
                    }
                    AllOr::None => {}
                    AllOr::Some(vbits) => {
                        target.reserve(vbits.true_count());
                        for i in vbits.set_indices() {
                            let v = slice[i];
                            if !v.is_nan() {
                                target.push(v);
                            }
                        }
                    }
                }
            }
            PType::F32 => {
                let slice = prim.as_slice::<f32>();
                match valid.bit_buffer() {
                    AllOr::All => {
                        target.reserve(slice.len());
                        for &v in slice {
                            if !v.is_nan() {
                                target.push(f64::from(v));
                            }
                        }
                    }
                    AllOr::None => {}
                    AllOr::Some(vbits) => {
                        target.reserve(vbits.true_count());
                        for i in vbits.set_indices() {
                            let v = slice[i];
                            if !v.is_nan() {
                                target.push(f64::from(v));
                            }
                        }
                    }
                }
            }
            PType::F16 => {
                let slice = prim.as_slice::<f16>();
                match valid.bit_buffer() {
                    AllOr::All => {
                        target.reserve(slice.len());
                        for &v in slice {
                            let f = v.to_f64();
                            if !f.is_nan() {
                                target.push(f);
                            }
                        }
                    }
                    AllOr::None => {}
                    AllOr::Some(vbits) => {
                        target.reserve(vbits.true_count());
                        for i in vbits.set_indices() {
                            let f = slice[i].to_f64();
                            if !f.is_nan() {
                                target.push(f);
                            }
                        }
                    }
                }
            }
            ptype => match_each_integer_ptype!(ptype, |T| {
                let slice = prim.as_slice::<T>();
                match valid.bit_buffer() {
                    AllOr::All => {
                        target.reserve(slice.len());
                        target.extend(slice.iter().map(|&v| v as f64));
                    }
                    AllOr::None => {}
                    AllOr::Some(vbits) => {
                        target.reserve(vbits.true_count());
                        target.extend(vbits.set_indices().map(|i| slice[i] as f64));
                    }
                }
            }),
        },
        Cells::Decimal(dec) => {
            let scale = match dtype {
                DType::Decimal(decimal, _) => i32::from(decimal.scale()),
                _ => 0,
            };
            let rows = valid.len();
            match_each_decimal_value_type!(dec.values_type(), |T| {
                let buf = dec.buffer::<T>();
                let slice = buf.as_slice();
                each_valid_row(valid, rows, |row| {
                    let wide = DecimalValue::from(slice[row])
                        .cast::<vortex::dtype::i256>()
                        .map(i256::from)
                        .unwrap_or(i256::ZERO);
                    let v = decimal_to_float(wide, scale);
                    if !v.is_nan() {
                        target.push(v);
                    }
                });
            });
        }
        _ => return Err(atoms::internal()),
    }
    Ok(8 * (target.len() - before) as i64)
}

#[allow(clippy::unnecessary_cast)]
fn update_samples_grouped(
    samples: &mut [Vec<f64>],
    cells: &Cells,
    valid: &Mask,
    groups: &[u32],
    dtype: &DType,
) -> Result<i64, Atom> {
    let mut held = 0i64;
    match cells {
        Cells::Bool(bits) => {
            each_valid(valid, groups, |row, group| {
                samples[group].push(f64::from(u8::from(bits.value(row))));
                held += 8;
            });
        }
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = prim.as_slice::<f64>();
                each_valid(valid, groups, |row, group| {
                    let v = slice[row];
                    if !v.is_nan() {
                        samples[group].push(v);
                        held += 8;
                    }
                });
            }
            PType::F32 => {
                let slice = prim.as_slice::<f32>();
                each_valid(valid, groups, |row, group| {
                    let v = f64::from(slice[row]);
                    if !v.is_nan() {
                        samples[group].push(v);
                        held += 8;
                    }
                });
            }
            PType::F16 => {
                let slice = prim.as_slice::<f16>();
                each_valid(valid, groups, |row, group| {
                    let v = slice[row].to_f64();
                    if !v.is_nan() {
                        samples[group].push(v);
                        held += 8;
                    }
                });
            }
            ptype => match_each_integer_ptype!(ptype, |T| {
                let slice = prim.as_slice::<T>();
                each_valid(valid, groups, |row, group| {
                    samples[group].push(slice[row] as f64);
                    held += 8;
                });
            }),
        },
        Cells::Decimal(dec) => {
            let scale = match dtype {
                DType::Decimal(decimal, _) => i32::from(decimal.scale()),
                _ => 0,
            };
            match_each_decimal_value_type!(dec.values_type(), |T| {
                let buf = dec.buffer::<T>();
                let slice = buf.as_slice();
                each_valid(valid, groups, |row, group| {
                    let wide = DecimalValue::from(slice[row])
                        .cast::<vortex::dtype::i256>()
                        .map(i256::from)
                        .unwrap_or(i256::ZERO);
                    let v = decimal_to_float(wide, scale);
                    if !v.is_nan() {
                        samples[group].push(v);
                        held += 8;
                    }
                });
            });
        }
        _ => return Err(atoms::internal()),
    }
    Ok(held)
}

#[allow(clippy::unnecessary_cast)]
fn update_moments_single(
    acc: &mut Moments,
    cells: &Cells,
    valid: &Mask,
    dtype: &DType,
) -> Result<(), Atom> {
    match cells {
        Cells::Bool(bits) => {
            let mut scratch = [0.0f64; MOMENTS_TILE];
            let mut n = 0usize;
            each_valid_row(valid, bits.len(), |row| {
                scratch[n] = f64::from(u8::from(bits.value(row)));
                n += 1;
                if n == MOMENTS_TILE {
                    moments_add_tile_non_nan(acc, &scratch);
                    n = 0;
                }
            });
            if n > 0 {
                moments_add_tile_non_nan(acc, &scratch[..n]);
            }
        }
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = prim.as_slice::<f64>();
                if valid.all_true() {
                    moments_add_f64_all_valid(acc, slice);
                } else {
                    moments_add_single_converted(acc, slice, valid, |v| v, true);
                }
            }
            PType::F32 => {
                moments_add_single_converted(acc, prim.as_slice::<f32>(), valid, f64::from, true);
            }
            PType::F16 => {
                moments_add_single_converted(
                    acc,
                    prim.as_slice::<f16>(),
                    valid,
                    |v| v.to_f64(),
                    true,
                );
            }
            ptype => match_each_integer_ptype!(ptype, |T| {
                moments_add_single_converted(acc, prim.as_slice::<T>(), valid, |v| v as f64, false);
            }),
        },
        Cells::Decimal(dec) => {
            let scale = match dtype {
                DType::Decimal(decimal, _) => i32::from(decimal.scale()),
                _ => 0,
            };
            let rows = valid.len();
            match_each_decimal_value_type!(dec.values_type(), |T| {
                let buf = dec.buffer::<T>();
                let slice = buf.as_slice();
                each_valid_row(valid, rows, |row| {
                    let wide = DecimalValue::from(slice[row])
                        .cast::<vortex::dtype::i256>()
                        .map(i256::from)
                        .unwrap_or(i256::ZERO);
                    let v = decimal_to_float(wide, scale);
                    if !v.is_nan() {
                        acc.add(v);
                    }
                });
            });
        }
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

#[allow(clippy::unnecessary_cast)]
fn update_moments_grouped(
    moments: &mut [Moments],
    cells: &Cells,
    valid: &Mask,
    groups: &[u32],
    dtype: &DType,
) -> Result<(), Atom> {
    match cells {
        Cells::Bool(bits) => {
            each_valid(valid, groups, |row, group| {
                moments[group].add(f64::from(u8::from(bits.value(row))));
            });
        }
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = prim.as_slice::<f64>();
                each_valid(valid, groups, |row, group| {
                    let v = slice[row];
                    if !v.is_nan() {
                        moments[group].add(v);
                    }
                });
            }
            PType::F32 => {
                let slice = prim.as_slice::<f32>();
                each_valid(valid, groups, |row, group| {
                    let v = f64::from(slice[row]);
                    if !v.is_nan() {
                        moments[group].add(v);
                    }
                });
            }
            PType::F16 => {
                let slice = prim.as_slice::<f16>();
                each_valid(valid, groups, |row, group| {
                    let v = slice[row].to_f64();
                    if !v.is_nan() {
                        moments[group].add(v);
                    }
                });
            }
            ptype => match_each_integer_ptype!(ptype, |T| {
                let slice = prim.as_slice::<T>();
                each_valid(valid, groups, |row, group| {
                    moments[group].add(slice[row] as f64);
                });
            }),
        },
        Cells::Decimal(dec) => {
            let scale = match dtype {
                DType::Decimal(decimal, _) => i32::from(decimal.scale()),
                _ => 0,
            };
            match_each_decimal_value_type!(dec.values_type(), |T| {
                let buf = dec.buffer::<T>();
                let slice = buf.as_slice();
                each_valid(valid, groups, |row, group| {
                    let wide = DecimalValue::from(slice[row])
                        .cast::<vortex::dtype::i256>()
                        .map(i256::from)
                        .unwrap_or(i256::ZERO);
                    let v = decimal_to_float(wide, scale);
                    if !v.is_nan() {
                        moments[group].add(v);
                    }
                });
            });
        }
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

/// What aggregates read of a batch.
#[derive(Clone, Copy)]
struct Inputs<'a> {
    columns: &'a [Option<Column>],
    arrays: &'a [ArrayRef],
    masks: &'a [Option<Mask>],
    /// The rows to use instead of those of the filter.
    distinct: Option<&'a Mask>,
    /// Which of the arrays are decoded and keep no other memory alive.
    compacted: &'a [bool],
    rows: usize,
}

impl Aggregate {
    /// Adds a batch whose rows belong to `groups` (`None` = single group 0 for all `rows`).
    /// Returns by how many bytes the state grew, not counting the fixed part that every group has.
    fn update(
        &mut self,
        inputs: Inputs,
        groups: Option<&[u32]>,
        ctx: &mut ExecutionCtx,
    ) -> Result<i64, Atom> {
        let Inputs {
            columns,
            arrays,
            masks,
            distinct,
            compacted,
            rows,
        } = inputs;
        if matches!(self.state, State::SharedSamples(_)) {
            return Ok(0);
        }
        let chosen = match (distinct, self.filter) {
            (Some(rows), _) => rows.clone(),
            (None, Some(filter)) => masks[filter].clone().ok_or_else(atoms::internal)?,
            (None, None) => Mask::new_true(rows),
        };
        let Some((input, dtype)) = &self.input else {
            if let State::Count(counts) = &mut self.state {
                match groups {
                    None => counts[0] += chosen.true_count() as u64,
                    Some(groups) => each_valid(&chosen, groups, |_, group| counts[group] += 1),
                }
            }
            return Ok(0);
        };
        let mut held = 0i64;
        if let State::Picked(picked) = &mut self.state {
            let last = self.operation == atoms::last();
            let compacted = compacted.get(*input).is_some_and(|&compacted| compacted);
            return picked.update(&arrays[*input], &chosen, groups, last, compacted, ctx);
        }
        let maximum = self.operation == atoms::max();
        if let State::Count(counts) = &mut self.state {
            let valid = arrays[*input]
                .validity()
                .and_then(|validity| validity.execute_mask(rows, ctx))
                .map_err(read_error)?;
            let wanted = self.operation == atoms::count();
            match groups {
                None => {
                    let present = (&valid & &chosen).true_count() as u64;
                    counts[0] += if wanted {
                        present
                    } else {
                        chosen.true_count() as u64 - present
                    };
                }
                Some(groups) => {
                    each_valid(&chosen, groups, |row, group| {
                        counts[group] += u64::from(valid.value(row) == wanted);
                    });
                }
            }
            return Ok(0);
        }
        let Some(column) = &columns[*input] else {
            let array = arrays.get(*input).ok_or_else(atoms::internal)?;
            return match (text_dictionaries(array), groups) {
                (Some(parts), None) => self.update_dictionaries(*input, parts, &chosen, ctx),
                _ => Err(atoms::internal()),
            };
        };
        let valid = &(&column.valid & &chosen);
        match &mut self.state {
            State::Integers(accs) => match groups {
                None => update_integers_single(&mut accs[0], &column.cells, valid)?,
                Some(groups) => update_integers_grouped(accs, &column.cells, valid, groups)?,
            },
            State::Floats(accs) => match groups {
                None => update_floats_single(&mut accs[0], &column.cells, valid)?,
                Some(groups) => update_floats_grouped(accs, &column.cells, valid, groups)?,
            },
            State::Decimals(sums, counts) => {
                let Cells::Decimal(dec) = &column.cells else {
                    return Err(atoms::internal());
                };
                let mut overflow = false;
                match_each_decimal_value_type!(dec.values_type(), |T| {
                    let buf = dec.buffer::<T>();
                    let slice = buf.as_slice();
                    match groups {
                        None => {
                            let mut sum = sums[0];
                            let mut cnt = counts[0];
                            each_valid_row(valid, rows, |row| {
                                let wide = DecimalValue::from(slice[row])
                                    .cast::<vortex::dtype::i256>()
                                    .map(i256::from)
                                    .unwrap_or(i256::ZERO);
                                match sum.checked_add(wide) {
                                    Some(s) => sum = s,
                                    None => overflow = true,
                                }
                                cnt += 1;
                            });
                            sums[0] = sum;
                            counts[0] = cnt;
                        }
                        Some(groups) => {
                            each_valid(valid, groups, |row, group| {
                                let wide = DecimalValue::from(slice[row])
                                    .cast::<vortex::dtype::i256>()
                                    .map(i256::from)
                                    .unwrap_or(i256::ZERO);
                                match sums[group].checked_add(wide) {
                                    Some(s) => sums[group] = s,
                                    None => overflow = true,
                                }
                                counts[group] += 1;
                            });
                        }
                    }
                });
                if overflow {
                    return Err(atoms::overflow());
                }
            }
            State::Fixed(best) => {
                update_fixed_extreme(best, &column.cells, valid, groups, rows, maximum)?;
            }
            State::Wide(best) => match &column.cells {
                Cells::Decimal(dec) => {
                    match_each_decimal_value_type!(dec.values_type(), |T| {
                        let buf = dec.buffer::<T>();
                        let slice = buf.as_slice();
                        match groups {
                            None => {
                                let mut cur = best[0];
                                each_valid_row(valid, rows, |row| {
                                    let wide = DecimalValue::from(slice[row])
                                        .cast::<vortex::dtype::i256>()
                                        .map(i256::from)
                                        .unwrap_or(i256::ZERO);
                                    let cell = from_decimal(wide);
                                    if cur.is_none_or(|known| better(maximum, cell.cmp(&known))) {
                                        cur = Some(cell);
                                    }
                                });
                                best[0] = cur;
                            }
                            Some(groups) => {
                                each_valid(valid, groups, |row, group| {
                                    let wide = DecimalValue::from(slice[row])
                                        .cast::<vortex::dtype::i256>()
                                        .map(i256::from)
                                        .unwrap_or(i256::ZERO);
                                    let cell = from_decimal(wide);
                                    if best[group]
                                        .is_none_or(|known| better(maximum, cell.cmp(&known)))
                                    {
                                        best[group] = Some(cell);
                                    }
                                });
                            }
                        }
                    });
                }
                Cells::Uuid(bytes) => {
                    let raw = bytes.as_slice::<u8>();
                    match groups {
                        None => {
                            let mut cur = best[0];
                            each_valid_row(valid, rows, |row| {
                                let mut cell = [0u8; WIDE];
                                cell[..16].copy_from_slice(&raw[row * 16..row * 16 + 16]);
                                if cur.is_none_or(|known| better(maximum, cell.cmp(&known))) {
                                    cur = Some(cell);
                                }
                            });
                            best[0] = cur;
                        }
                        Some(groups) => {
                            each_valid(valid, groups, |row, group| {
                                let mut cell = [0u8; WIDE];
                                cell[..16].copy_from_slice(&raw[row * 16..row * 16 + 16]);
                                if best[group].is_none_or(|known| better(maximum, cell.cmp(&known)))
                                {
                                    best[group] = Some(cell);
                                }
                            });
                        }
                    }
                }
                _ => return Err(atoms::internal()),
            },
            State::Bytes(best) => {
                let Cells::Bytes(cells) = &column.cells else {
                    return Err(atoms::internal());
                };
                match groups {
                    None => {
                        each_valid_row(valid, rows, |row| {
                            let cell = cells.get(row);
                            if best[0]
                                .cmp_candidate(cell)
                                .is_none_or(|ord| better(maximum, ord))
                            {
                                let next = SsoBytes::from_slice(cell);
                                held += next.heap_bytes() - best[0].heap_bytes();
                                best[0] = next;
                            }
                        });
                    }
                    Some(groups) => {
                        each_valid(valid, groups, |row, group| {
                            let cell = cells.get(row);
                            if best[group]
                                .cmp_candidate(cell)
                                .is_none_or(|ord| better(maximum, ord))
                            {
                                let next = SsoBytes::from_slice(cell);
                                held += next.heap_bytes() - best[group].heap_bytes();
                                best[group] = next;
                            }
                        });
                    }
                }
            }
            State::DistinctFixed(DistinctFixed::Single(sharded)) => {
                held += update_distinct_fixed(sharded, &column.cells, valid, rows)?;
            }
            State::DistinctFixed(DistinctFixed::Grouped(pairs)) => {
                let groups = groups.ok_or_else(atoms::internal)?;
                let budget = Budget::new(u64::MAX);
                pairs.update(&column.cells, valid, groups, &Watch::new(None), &budget)?;
                held += budget.held() as i64;
            }
            State::DistinctBytes(DistinctBytes::Grouped(pairs)) => {
                let groups = groups.ok_or_else(atoms::internal)?;
                let budget = Budget::new(u64::MAX);
                pairs.update(&column.cells, valid, groups, &Watch::new(None), &budget)?;
                held += budget.held() as i64;
            }
            State::DistinctBytes(distinct) => {
                let mut err = None;
                let mut insert = |bytes: &[u8]| {
                    if err.is_none() {
                        match distinct.insert_single(bytes) {
                            Ok(d) => held += d,
                            Err(e) => err = Some(e),
                        }
                    }
                };
                match &column.cells {
                    Cells::Bytes(strings) => {
                        each_valid_row(valid, rows, |row| insert(strings.get(row)));
                    }
                    Cells::Uuid(bytes) => {
                        let raw = bytes.as_slice::<u8>();
                        each_valid_row(valid, rows, |row| insert(&raw[row * 16..row * 16 + 16]));
                    }
                    Cells::Decimal(dec) => {
                        match_each_decimal_value_type!(dec.values_type(), |T| {
                            let buf = dec.buffer::<T>();
                            let slice = buf.as_slice();
                            each_valid_row(valid, rows, |row| {
                                let wide = DecimalValue::from(slice[row])
                                    .cast::<vortex::dtype::i256>()
                                    .map(i256::from)
                                    .unwrap_or(i256::ZERO);
                                insert(&from_decimal(wide));
                            });
                        });
                    }
                    _ => return Err(atoms::internal()),
                }
                if let Some(e) = err {
                    return Err(e);
                }
            }
            State::Samples(samples) => {
                held += match groups {
                    None => update_samples_single(&mut samples[0], &column.cells, valid, dtype)?,
                    Some(groups) => {
                        update_samples_grouped(samples, &column.cells, valid, groups, dtype)?
                    }
                };
            }
            State::Moments(moments) => match groups {
                None => update_moments_single(&mut moments[0], &column.cells, valid, dtype)?,
                Some(groups) => {
                    update_moments_grouped(moments, &column.cells, valid, groups, dtype)?;
                }
            },
            State::Count(_) | State::Picked(_) | State::SharedSamples(_) => {
                return Err(atoms::internal());
            }
        }
        Ok(held)
    }

    /// Adds a batch of text without keys, of which each part may have a dictionary. Neither
    /// extremes nor distinct values depend on how often a value is there.
    fn update_dictionaries(
        &mut self,
        input: usize,
        parts: Vec<ArrayRef>,
        chosen: &Mask,
        ctx: &mut ExecutionCtx,
    ) -> Result<i64, Atom> {
        let mut columns: Vec<Option<Column>> = (0..=input).map(|_| None).collect();
        let (mut held, mut start) = (0, 0);
        for part in parts {
            let rows = chosen.slice(start..start + part.len());
            start += part.len();
            let (column, rows) = match dictionary(&part) {
                Some(dict) => {
                    let used = used_values(&dict, Some(&rows), ctx)?;
                    (Column::read(dict.values().clone(), ctx)?, used)
                }
                None => (Column::read(part, ctx)?, rows),
            };
            columns[input] = Some(column);
            let inputs = Inputs {
                columns: &columns,
                arrays: &[],
                masks: &[],
                distinct: Some(&rows),
                compacted: &[],
                rows: rows.len(),
            };
            held += self.update(inputs, None, ctx)?;
        }
        Ok(held)
    }

    /// Adds the state of a later part, whose groups are numbered by `groups` here. Returns by how
    /// many bytes the state grew, as `update` does.
    fn merge(&mut self, other: Self, groups: &[u32], watch: &Watch) -> Result<i64, Atom> {
        let mut held = 0i64;
        let maximum = self.operation == atoms::max();
        let last = self.operation == atoms::last();
        let pairs = groups.iter().map(|group| *group as usize);
        match (&mut self.state, other.state) {
            (State::Count(into), State::Count(from)) => {
                pairs
                    .zip(from)
                    .for_each(|(group, count)| into[group] += count);
            }
            (State::Integers(into), State::Integers(from)) => {
                for (group, acc) in pairs.zip(from) {
                    into[group].merge(acc);
                }
            }
            (State::Floats(into), State::Floats(from)) => {
                for (group, acc) in pairs.zip(from) {
                    into[group].total.merge(acc.total);
                    into[group].count += acc.count;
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
            (State::Bytes(best), State::Bytes(more)) => {
                for (group, candidate) in pairs.zip(more) {
                    if let Some(cand_bytes) = candidate.as_slice()
                        && best[group]
                            .cmp_candidate(cand_bytes)
                            .is_none_or(|ord| better(maximum, ord))
                    {
                        held += candidate.heap_bytes() - best[group].heap_bytes();
                        best[group] = candidate;
                    }
                }
            }
            (State::Picked(picked), State::Picked(more)) => {
                held += picked.merge(more, groups, last)?
            }
            (
                State::DistinctFixed(DistinctFixed::Single(into)),
                State::DistinctFixed(DistinctFixed::Single(more)),
            ) => {
                held += into.merge(more, watch)?;
            }
            (
                State::DistinctFixed(DistinctFixed::Grouped(pairs)),
                State::DistinctFixed(DistinctFixed::Grouped(more)),
            ) => {
                held += pairs.merge(&more, groups, watch)? as i64;
            }
            (
                State::DistinctBytes(DistinctBytes::Single(into)),
                State::DistinctBytes(DistinctBytes::Single(more)),
            ) => {
                held += into.merge(more, watch)?;
            }
            (
                State::DistinctBytes(DistinctBytes::Grouped(pairs)),
                State::DistinctBytes(DistinctBytes::Grouped(more)),
            ) => {
                held += pairs.merge(&more, groups, watch)? as i64;
            }
            (State::Samples(samples), State::Samples(more)) => {
                for (group, more) in pairs.zip(more) {
                    held += 8 * more.len() as i64;
                    // Taking over the first samples of a group saves a copy.
                    if samples[group].is_empty() {
                        samples[group] = more;
                    } else {
                        samples[group].extend(more);
                    }
                }
            }
            (State::SharedSamples(_), State::SharedSamples(_)) => {}
            (State::Moments(moments), State::Moments(more)) => {
                for (group, more) in pairs.zip(more) {
                    moments[group].merge(more);
                }
            }
            _ => return Err(atoms::internal()),
        }
        Ok(held)
    }

    fn finish(self, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
        let nullable = Nullability::Nullable;
        let mean = self.operation == atoms::mean();
        let deviation = self.operation == atoms::stddev();
        let share = self.share;
        let dtype = self.input.map(|(_, dtype)| dtype);
        let known = || dtype.clone().ok_or_else(atoms::internal);
        match self.state {
            State::Count(counts) => {
                Ok(PrimitiveArray::new(Buffer::from(counts), Validity::NonNullable).into_array())
            }
            State::DistinctFixed(DistinctFixed::Single(sharded)) => Ok(PrimitiveArray::new(
                Buffer::from(vec![sharded.len() as u64]),
                Validity::NonNullable,
            )
            .into_array()),
            State::DistinctFixed(DistinctFixed::Grouped(pairs)) => Ok(PrimitiveArray::new(
                Buffer::from(pairs.counts()),
                Validity::NonNullable,
            )
            .into_array()),
            State::DistinctBytes(DistinctBytes::Single(sharded)) => Ok(PrimitiveArray::new(
                Buffer::from(vec![sharded.len() as u64]),
                Validity::NonNullable,
            )
            .into_array()),
            State::DistinctBytes(DistinctBytes::Grouped(pairs)) => Ok(PrimitiveArray::new(
                Buffer::from(pairs.counts()),
                Validity::NonNullable,
            )
            .into_array()),
            State::Integers(accs) => {
                let len = accs.len();
                let signed = known()?.is_signed_int();
                if mean {
                    let mut values = Vec::with_capacity(len);
                    let mut valid = BitBufferMut::with_capacity(len);
                    for acc in accs {
                        if acc.count == 0 {
                            values.push(0.0f64);
                            valid.append(false);
                        } else {
                            values.push(acc.get() as f64 / acc.count as f64);
                            valid.append(true);
                        }
                    }
                    Ok(PrimitiveArray::new(
                        Buffer::from(values),
                        Validity::from_bit_buffer(valid.freeze(), nullable),
                    )
                    .into_array())
                } else if signed {
                    let mut values = Vec::with_capacity(len);
                    let mut valid = BitBufferMut::with_capacity(len);
                    for acc in accs {
                        if acc.count == 0 {
                            values.push(0i64);
                            valid.append(false);
                        } else {
                            let sum = i64::try_from(acc.get()).map_err(|_| atoms::overflow())?;
                            values.push(sum);
                            valid.append(true);
                        }
                    }
                    Ok(PrimitiveArray::new(
                        Buffer::from(values),
                        Validity::from_bit_buffer(valid.freeze(), nullable),
                    )
                    .into_array())
                } else {
                    let mut values = Vec::with_capacity(len);
                    let mut valid = BitBufferMut::with_capacity(len);
                    for acc in accs {
                        if acc.count == 0 {
                            values.push(0u64);
                            valid.append(false);
                        } else {
                            let sum = u64::try_from(acc.get()).map_err(|_| atoms::overflow())?;
                            values.push(sum);
                            valid.append(true);
                        }
                    }
                    Ok(PrimitiveArray::new(
                        Buffer::from(values),
                        Validity::from_bit_buffer(valid.freeze(), nullable),
                    )
                    .into_array())
                }
            }
            State::Floats(accs) => {
                let len = accs.len();
                let mut values = Vec::with_capacity(len);
                let mut valid = BitBufferMut::with_capacity(len);
                for acc in accs {
                    if acc.count == 0 {
                        values.push(0.0f64);
                        valid.append(false);
                    } else {
                        let v = acc.total.value();
                        values.push(if mean { v / acc.count as f64 } else { v });
                        valid.append(true);
                    }
                }
                Ok(PrimitiveArray::new(
                    Buffer::from(values),
                    Validity::from_bit_buffer(valid.freeze(), nullable),
                )
                .into_array())
            }
            State::Samples(samples) => {
                let len = samples.len();
                let mut values = Vec::with_capacity(len);
                let mut valid = BitBufferMut::with_capacity(len);
                for mut group_samples in samples {
                    match quantile(&mut group_samples, share) {
                        Some(v) => {
                            values.push(v);
                            valid.append(true);
                        }
                        None => {
                            values.push(0.0f64);
                            valid.append(false);
                        }
                    }
                }
                Ok(PrimitiveArray::new(
                    Buffer::from(values),
                    Validity::from_bit_buffer(valid.freeze(), nullable),
                )
                .into_array())
            }
            State::SharedSamples(_) => Err(atoms::internal()),
            State::Moments(moments) => {
                let len = moments.len();
                let mut values = Vec::with_capacity(len);
                let mut valid = BitBufferMut::with_capacity(len);
                for m in moments {
                    match m.variance() {
                        Some(v) => {
                            values.push(if deviation { v.sqrt() } else { v });
                            valid.append(true);
                        }
                        None => {
                            values.push(0.0f64);
                            valid.append(false);
                        }
                    }
                }
                Ok(PrimitiveArray::new(
                    Buffer::from(values),
                    Validity::from_bit_buffer(valid.freeze(), nullable),
                )
                .into_array())
            }
            State::Decimals(sums, counts) => {
                let DType::Decimal(source, _) = known()? else {
                    return Err(atoms::internal());
                };
                let len = sums.len();
                if mean {
                    let scale = i32::from(source.scale());
                    let mut values = Vec::with_capacity(len);
                    let mut valid = BitBufferMut::with_capacity(len);
                    for (sum, count) in sums.into_iter().zip(counts) {
                        if count == 0 {
                            values.push(0.0f64);
                            valid.append(false);
                        } else {
                            values.push(decimal_to_float(sum, scale) / count as f64);
                            valid.append(true);
                        }
                    }
                    return Ok(PrimitiveArray::new(
                        Buffer::from(values),
                        Validity::from_bit_buffer(valid.freeze(), nullable),
                    )
                    .into_array());
                }
                let precision = source.precision().saturating_add(10).min(MAX_PRECISION);
                let target = DecimalDType::try_new(precision, source.scale())
                    .map_err(|_| atoms::internal())?;
                let mut valid = BitBufferMut::with_capacity(len);
                match_each_decimal_value_type!(target.canonical_values_type(), |T| {
                    let mut values = Vec::with_capacity(len);
                    for (sum, count) in sums.into_iter().zip(counts) {
                        if count == 0 {
                            values.push(T::default());
                            valid.append(false);
                        } else {
                            let cast = DecimalValue::I256(sum.into())
                                .cast::<T>()
                                .ok_or_else(atoms::overflow)?;
                            values.push(cast);
                            valid.append(true);
                        }
                    }
                    let validity = Validity::from_bit_buffer(valid.freeze(), nullable);
                    DecimalArray::try_new(Buffer::from(values), target, validity, ctx)
                        .map(IntoArray::into_array)
                        .map_err(|_| atoms::overflow())
                })
            }
            State::Fixed(best) => {
                let dtype = known()?.as_nullable();
                build_fixed_column(&best, &dtype)
            }
            State::Wide(best) => {
                let dtype = known()?.as_nullable();
                let len = best.len();
                if let DType::Decimal(decimal_dtype, _) = dtype {
                    let mut valid = BitBufferMut::with_capacity(len);
                    return match_each_decimal_value_type!(
                        decimal_dtype.canonical_values_type(),
                        |T| {
                            let mut values = Vec::with_capacity(len);
                            for cell in best {
                                match cell {
                                    None => {
                                        values.push(T::default());
                                        valid.append(false);
                                    }
                                    Some(cell) => {
                                        let cast = DecimalValue::I256(to_decimal(cell).into())
                                            .cast::<T>()
                                            .ok_or_else(atoms::internal)?;
                                        values.push(cast);
                                        valid.append(true);
                                    }
                                }
                            }
                            let validity = Validity::from_bit_buffer(valid.freeze(), nullable);
                            DecimalArray::try_new(
                                Buffer::from(values),
                                decimal_dtype,
                                validity,
                                ctx,
                            )
                            .map(IntoArray::into_array)
                            .map_err(|_| atoms::internal())
                        }
                    );
                }
                // UUID extension (FixedSizeList<u8, 16>)
                let DType::Extension(ext) = dtype else {
                    return Err(atoms::internal());
                };
                let mut raw = Vec::with_capacity(len * 16);
                let mut valid = BitBufferMut::with_capacity(len);
                for cell in best {
                    match cell {
                        None => {
                            raw.extend_from_slice(&[0u8; 16]);
                            valid.append(false);
                        }
                        Some(cell) => {
                            raw.extend_from_slice(&cell[..16]);
                            valid.append(true);
                        }
                    }
                }
                let elem_validity = match ext.storage_dtype() {
                    DType::FixedSizeList(elem, _, _) => Validity::from(elem.nullability()),
                    _ => Validity::NonNullable,
                };
                let elements = PrimitiveArray::new(Buffer::from(raw), elem_validity).into_array();
                let validity = Validity::from_bit_buffer(valid.freeze(), nullable);
                let fsl = FixedSizeListArray::try_new(elements, 16, validity, len)
                    .map_err(|_| atoms::internal())?
                    .into_array();
                ExtensionArray::try_new(ext, fsl)
                    .map(IntoArray::into_array)
                    .map_err(|_| atoms::internal())
            }
            State::Bytes(best) => {
                let dtype = known()?.as_nullable();
                let text = matches!(dtype, DType::Utf8(_));
                let mut builder =
                    VarBinViewBuilder::with_capacity_in(dtype, best.len(), ctx.allocator().clone());
                for item in best {
                    match item.as_slice() {
                        None => builder.append_null(),
                        Some(bytes) => {
                            if text {
                                std::str::from_utf8(bytes).map_err(|_| atoms::invalid_format())?;
                            }
                            builder.append_value(bytes);
                        }
                    }
                }
                Ok(builder.finish())
            }
            State::Picked(picked) => picked.finish(&known()?.as_nullable(), ctx),
        }
    }
}

/// Builds a `BoolArray`, `PrimitiveArray`, or primitive-backed `ExtensionArray` directly from
/// encoded `Option<u64>` cells without `Scalar` round-trips.
fn build_fixed_column(cells: &[Option<u64>], dtype: &DType) -> Result<ArrayRef, Atom> {
    let len = cells.len();
    let nullability = dtype.nullability();
    let (storage_dtype, ext) = match dtype {
        DType::Extension(ext) => (ext.storage_dtype(), Some(ext.clone())),
        other => (other, None),
    };
    let build_validity = |cells: &[Option<u64>]| -> Validity {
        if nullability == Nullability::NonNullable {
            return Validity::NonNullable;
        }
        let mut bits = BitBufferMut::with_capacity(cells.len());
        for cell in cells {
            bits.append(cell.is_some());
        }
        Validity::from_bit_buffer(bits.freeze(), nullability)
    };
    let storage: ArrayRef = match storage_dtype {
        DType::Bool(_) => {
            let mut bits = BitBufferMut::with_capacity(len);
            for cell in cells {
                bits.append(cell.is_some_and(|v| v != 0));
            }
            BoolArray::new(bits.freeze(), build_validity(cells)).into_array()
        }
        DType::Primitive(ptype, _) => {
            let validity = build_validity(cells);
            match ptype {
                PType::U8 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.unwrap_or(0) as u8)
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::U16 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.unwrap_or(0) as u16)
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::U32 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.unwrap_or(0) as u32)
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::U64 => PrimitiveArray::new(
                    Buffer::from(cells.iter().map(|c| c.unwrap_or(0)).collect::<Vec<_>>()),
                    validity,
                )
                .into_array(),
                PType::I8 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.map_or(0, |v| to_signed(v) as i8))
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::I16 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.map_or(0, |v| to_signed(v) as i16))
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::I32 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.map_or(0, |v| to_signed(v) as i32))
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::I64 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.map_or(0, to_signed))
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::F16 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.map_or(f16::ZERO, |v| f16::from_f64(to_float(v))))
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::F32 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.map_or(0.0f32, |v| to_float(v) as f32))
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
                PType::F64 => PrimitiveArray::new(
                    Buffer::from(
                        cells
                            .iter()
                            .map(|c| c.map_or(0.0f64, to_float))
                            .collect::<Vec<_>>(),
                    ),
                    validity,
                )
                .into_array(),
            }
        }
        _ => return Err(atoms::internal()),
    };
    match ext {
        Some(ext) => ExtensionArray::try_new(ext, storage)
            .map(IntoArray::into_array)
            .map_err(|_| atoms::internal()),
        None => Ok(storage),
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

/// Bytes of values that were replaced and are not freed yet, beside as many as are in use.
const PICKED_SLACK: u64 = 1024 * 1024;
/// Parts that are joined at first. The number doubles each time.
const PICKED_PARTS: usize = 64;

/// The part and the row in it that holds the value of a group.
type Place = (u32, u32);
/// The place of a value that was not found yet.
const NOWHERE: Place = (u32::MAX, 0);

/// The bytes that each row of a decoded column takes. A few long values among short ones make an
/// average useless.
enum Widths {
    Each(u64),
    Text(VarBinViewArray),
    /// Those of nested columns.
    Rows(Vec<u64>),
}

impl Widths {
    fn new(values: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<Self, Atom> {
        let rows = values.len();
        Ok(
            match values
                .clone()
                .execute::<Canonical>(ctx)
                .map_err(read_error)?
            {
                Canonical::VarBinView(array) => Self::Text(array),
                Canonical::Extension(array) => Self::new(array.storage_array(), ctx)?,
                Canonical::Struct(array) => {
                    let mut widths = vec![0; rows];
                    for field in array.iter_unmasked_fields() {
                        let field = Self::new(field, ctx)?;
                        for (row, width) in widths.iter_mut().enumerate() {
                            *width += field.get(row);
                        }
                    }
                    Self::Rows(widths)
                }
                Canonical::FixedSizeList(array) => {
                    let size = array.list_size() as usize;
                    let elements = Self::new(array.elements(), ctx)?;
                    if let Self::Each(width) = elements {
                        return Ok(Self::Each(width * size as u64));
                    }
                    let ends = elements.ends(array.elements().len());
                    let width = |row| ends[(row + 1) * size] - ends[row * size];
                    Self::Rows((0..rows).map(width).collect())
                }
                Canonical::List(array) => {
                    let ends = Self::new(array.elements(), ctx)?.ends(array.elements().len());
                    let width = |row| {
                        let start = array.offset_at(row, ctx);
                        // Beside its elements, a list has an offset and a size.
                        16 + ends[start + array.size_at(row, ctx)] - ends[start]
                    };
                    Self::Rows((0..rows).map(width).collect())
                }
                _ => Self::Each(values.nbytes().div_ceil(rows.max(1) as u64)),
            },
        )
    }

    fn get(&self, row: usize) -> u64 {
        match self {
            Self::Each(width) => *width,
            Self::Text(array) => {
                let view = &array.views()[row];
                let long = if view.is_inlined() { 0 } else { view.len() };
                size_of::<BinaryView>() as u64 + u64::from(long)
            }
            Self::Rows(widths) => widths[row],
        }
    }

    fn sum(&self, rows: usize) -> u64 {
        match self {
            Self::Each(width) => width * rows as u64,
            _ => (0..rows).map(|row| self.get(row)).sum(),
        }
    }

    /// The bytes before each row, and those of all rows.
    fn ends(&self, rows: usize) -> Vec<u64> {
        let mut end = 0;
        let mut ends = Vec::with_capacity(rows + 1);
        ends.push(0);
        for row in 0..rows {
            end += self.get(row);
            ends.push(end);
        }
        ends
    }
}

/// The first or last value of each group that is not null. Reading single values of an encoded
/// column is slow, so those that a batch adds are taken from it together.
struct Picked {
    /// Columns that keep no other memory alive.
    parts: Vec<(ArrayRef, Widths)>,
    places: Vec<Place>,
    /// Bytes of the values in use, and of all.
    used: u64,
    stored: u64,
    /// The number of parts from which they are joined.
    most: usize,
    /// Whether the last batch added few first values, as those of most groups are known.
    settled: Arc<AtomicBool>,
}

impl Default for Picked {
    fn default() -> Self {
        Self {
            parts: Vec::new(),
            places: Vec::new(),
            used: 0,
            stored: 0,
            most: PICKED_PARTS,
            settled: Arc::default(),
        }
    }
}

impl Picked {
    /// Adds a batch. `compacted` tells that `array` is decoded and keeps no other memory alive.
    fn update(
        &mut self,
        array: &ArrayRef,
        chosen: &Mask,
        groups: Option<&[u32]>,
        last: bool,
        compacted: bool,
        ctx: &mut ExecutionCtx,
    ) -> Result<i64, Atom> {
        if groups.is_none() && !last && self.places[0] != NOWHERE {
            return Ok(0);
        }
        let valid = array
            .validity()
            .and_then(|validity| validity.execute_mask(array.len(), ctx))
            .map_err(read_error)?;
        let mask = &valid & chosen;
        let Some(groups) = groups else {
            let row = if last { mask.last() } else { mask.first() };
            let Some(row) = row else {
                return Ok(0);
            };
            // One value is read faster on its own.
            let value = array.execute_scalar(row, ctx).map_err(read_error)?;
            let before = self.used;
            self.used = value.approx_nbytes() as u64;
            self.stored = self.used;
            self.parts = vec![(
                ConstantArray::new(value, 1).into_array(),
                Widths::Each(self.used),
            )];
            self.places[0] = (0, 0);
            return Ok(self.used as i64 - before as i64);
        };
        let row = |row: usize| (row, groups[row]);
        match (mask.bit_buffer(), last) {
            (AllOr::None, _) => Ok(0),
            (AllOr::All, false) => {
                self.add(array, (0..groups.len()).map(row), last, compacted, ctx)
            }
            (AllOr::All, true) => {
                let rows = (0..groups.len()).rev();
                self.add(array, rows.map(row), last, compacted, ctx)
            }
            (AllOr::Some(bits), false) => {
                self.add(array, bits.set_indices().map(row), last, compacted, ctx)
            }
            (AllOr::Some(bits), true) => {
                let rows: Vec<usize> = bits.set_indices().collect();
                let rows = rows.into_iter().rev();
                self.add(array, rows.map(row), last, compacted, ctx)
            }
        }
    }

    /// Adds rows of `array` with their groups. The first one of a group counts, so the rows come
    /// in reverse for last values.
    fn add(
        &mut self,
        array: &ArrayRef,
        rows: impl Iterator<Item = (usize, u32)>,
        last: bool,
        compacted: bool,
        ctx: &mut ExecutionCtx,
    ) -> Result<i64, Atom> {
        let before = self.used;
        let part = u32::try_from(self.parts.len()).map_err(|_| atoms::resource_limit())?;
        let mut picked: Vec<(usize, u32)> = Vec::new();
        for (row, group) in rows {
            let place = &mut self.places[group as usize];
            if *place == NOWHERE {
                *place = (part, 0);
            } else if last && place.0 != part {
                self.used -= self.parts[place.0 as usize].1.get(place.1 as usize);
                *place = (part, 0);
            } else {
                continue;
            }
            picked.push((row, group));
        }
        if !last {
            let few = picked.len() < array.len() / 8;
            self.settled.store(few, AtomicOrdering::Relaxed);
        }
        if picked.is_empty() {
            return Ok(0);
        }
        if last {
            picked.reverse();
        }
        // Taking most rows of a column would only copy it.
        let all =
            compacted && picked.len() >= array.len() / 2 && u32::try_from(array.len()).is_ok();
        let values = if all {
            for &(row, group) in &picked {
                self.places[group as usize].1 = row as u32;
            }
            array.clone()
        } else {
            for (index, &(_, group)) in picked.iter().enumerate() {
                self.places[group as usize].1 = index as u32;
            }
            let rows = row_indices(picked.iter().map(|&(row, _)| row as u64).collect());
            let values = array.take(rows).and_then(|values| compact(values, ctx));
            values.map_err(read_error)?
        };
        let widths = Widths::new(&values, ctx)?;
        for &(_, group) in &picked {
            self.used += widths.get(self.places[group as usize].1 as usize);
        }
        self.stored += widths.sum(values.len());
        self.parts.push((values, widths));
        if self.parts.len() > self.most || self.stored > 2 * self.used + PICKED_SLACK {
            self.join(ctx)?;
        }
        Ok(self.used as i64 - before as i64)
    }

    /// Adds the values of a later part of the data, whose groups are numbered by `groups` here.
    fn merge(&mut self, more: Self, groups: &[u32], last: bool) -> Result<i64, Atom> {
        let mut ctx = request::executor()?.session.create_execution_ctx();
        let mut rows: Vec<Vec<(usize, u32)>> = vec![Vec::new(); more.parts.len()];
        for (&(part, row), &group) in more.places.iter().zip(groups) {
            if let Some(rows) = rows.get_mut(part as usize) {
                rows.push((row as usize, group));
            }
        }
        let mut held = 0;
        for ((values, _), mut rows) in more.parts.into_iter().zip(rows) {
            // The numbers of a batch may stand for the same group, whose first row then counts.
            if !rows.is_sorted() {
                rows.sort_unstable();
            }
            held += if last {
                self.add(&values, rows.into_iter().rev(), last, true, &mut ctx)?
            } else {
                self.add(&values, rows.into_iter(), last, true, &mut ctx)?
            };
        }
        Ok(held)
    }

    /// Copies the values in use to a single part, which frees the others.
    fn join(&mut self, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        if self.parts.len() > self.most {
            self.most *= 2;
        }
        let rows = self.rows().flatten().collect();
        let values = self.take(row_indices(rows), ctx)?;
        let known = self.places.iter_mut().filter(|place| **place != NOWHERE);
        for (row, place) in known.enumerate() {
            *place = (0, row as u32);
        }
        let widths = Widths::new(&values, ctx)?;
        self.used = widths.sum(values.len());
        self.stored = self.used;
        self.parts = vec![(values, widths)];
        Ok(())
    }

    /// The row of each group in all parts one after the other.
    fn rows(&self) -> impl Iterator<Item = Option<u64>> {
        let mut end = 0;
        let starts: Vec<u64> = self
            .parts
            .iter()
            .map(|(values, _)| {
                let start = end;
                end += values.len() as u64;
                start
            })
            .collect();
        self.places
            .iter()
            .map(move |&(part, row)| Some(starts.get(part as usize)? + u64::from(row)))
    }

    /// Takes rows of all parts, which are used up.
    fn take(&mut self, rows: ArrayRef, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
        let mut parts: Vec<ArrayRef> = std::mem::take(&mut self.parts)
            .into_iter()
            .map(|(values, _)| values)
            .collect();
        let values = if parts.len() == 1 {
            parts.remove(0)
        } else {
            let dtype = parts.first().ok_or_else(atoms::internal)?.dtype().clone();
            let parts = ChunkedArray::try_new(parts, dtype).map_err(read_error)?;
            decoded(&parts.into_array(), ctx)?
        };
        values
            .take(rows)
            .and_then(|values| compact(values, ctx))
            .map_err(read_error)
    }

    fn finish(mut self, dtype: &DType, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
        if self.parts.is_empty() {
            return build(dtype, self.places.iter(), |_| Ok(None));
        }
        let mut found = BitBufferMut::with_capacity(self.places.len());
        let mut rows = Vec::with_capacity(self.places.len());
        for row in self.rows() {
            found.append(row.is_some());
            rows.push(row.unwrap_or(0));
        }
        let found = Validity::from_bit_buffer(found.freeze(), Nullability::Nullable);
        let rows = PrimitiveArray::new(Buffer::from(rows), found);
        let values = self.take(rows.into_array(), ctx)?;
        if values.dtype() == dtype {
            Ok(values)
        } else {
            let values = values.cast(dtype.clone()).map_err(read_error)?;
            decoded(&values, ctx)
        }
    }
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

/// Helper to assign group IDs for a fixed-width key column (`Cells::Bool` or `Cells::Primitive`)
/// with `valid.all_true()` split outside the loop and dense-array / hash-map fast paths.
#[allow(clippy::unnecessary_cast)]
fn assign_fixed_column(
    index: &mut FixedIndex,
    column: &Column,
    rows: usize,
    numbers: &mut Vec<u32>,
    held: &mut u64,
) -> Result<(), Atom> {
    macro_rules! assign_slice {
        ($len:expr, $get:expr) => {{
            let all = column.valid.all_true();
            if matches!(index.lookup, FixedLookup::Empty) && index.dense_eligible {
                let mut min_k = u64::MAX;
                let mut max_k = 0u64;
                let mut any = false;
                if all {
                    for r in 0..$len {
                        let k = $get(r);
                        if k < min_k {
                            min_k = k;
                        }
                        if k > max_k {
                            max_k = k;
                        }
                        any = true;
                    }
                } else {
                    for r in 0..$len {
                        if column.valid.value(r) {
                            let k = $get(r);
                            if k < min_k {
                                min_k = k;
                            }
                            if k > max_k {
                                max_k = k;
                            }
                            any = true;
                        }
                    }
                }
                if any {
                    index.init_dense_or_hash(min_k, max_k, $len);
                }
            }
            let mut row = 0usize;
            let mut out_of_range = false;
            // Dense direct-index fast path (0 hashing!)
            if let FixedLookup::Dense { base, slots } = &mut index.lookup {
                let b = *base;
                let cap = slots.len() as u64;
                if all {
                    while row < $len {
                        let k = $get(row);
                        let idx = k.wrapping_sub(b);
                        if idx < cap {
                            let slot = &mut slots[idx as usize];
                            if *slot != 0 {
                                numbers.push(*slot - 1);
                            } else {
                                let g = index.order.len() as u32;
                                index.order.push(Some(k));
                                *held += GROUP_FIXED as u64;
                                *slot = g + 1;
                                numbers.push(g);
                            }
                            row += 1;
                        } else {
                            out_of_range = true;
                            break;
                        }
                    }
                } else {
                    while row < $len {
                        if column.valid.value(row) {
                            let k = $get(row);
                            let idx = k.wrapping_sub(b);
                            if idx < cap {
                                let slot = &mut slots[idx as usize];
                                if *slot != 0 {
                                    numbers.push(*slot - 1);
                                } else {
                                    let g = index.order.len() as u32;
                                    index.order.push(Some(k));
                                    *held += GROUP_FIXED as u64;
                                    *slot = g + 1;
                                    numbers.push(g);
                                }
                                row += 1;
                            } else {
                                out_of_range = true;
                                break;
                            }
                        } else {
                            let g = *index.null.get_or_insert_with(|| {
                                let g = index.order.len() as u32;
                                index.order.push(None);
                                g
                            });
                            numbers.push(g);
                            row += 1;
                        }
                    }
                }
            }
            if out_of_range {
                let g = index.get_or_insert($get(row), held);
                numbers.push(g);
                row += 1;
            }
            // Remaining rows (either Hash path, or after a dense expansion/spill)
            if row < $len {
                if let FixedLookup::Hash(groups) = &mut index.lookup {
                    // The same key often comes several times in a row.
                    let mut last = None;
                    let mut group = |k: u64, order: &mut Vec<Option<u64>>| match last {
                        Some((key, g)) if key == k => g,
                        _ => {
                            let g = *groups.entry(k).or_insert_with(|| {
                                let g = order.len() as u32;
                                order.push(Some(k));
                                *held += GROUP_FIXED as u64;
                                g
                            });
                            last = Some((k, g));
                            g
                        }
                    };
                    if all {
                        for r in row..$len {
                            numbers.push(group($get(r), &mut index.order));
                        }
                    } else {
                        for r in row..$len {
                            let g = if column.valid.value(r) {
                                group($get(r), &mut index.order)
                            } else {
                                *index.null.get_or_insert_with(|| {
                                    let g = index.order.len() as u32;
                                    index.order.push(None);
                                    g
                                })
                            };
                            numbers.push(g);
                        }
                    }
                } else {
                    // Expanded dense (still Dense) or Empty (all-null batch)
                    if all {
                        for r in row..$len {
                            numbers.push(index.get_or_insert($get(r), held));
                        }
                    } else {
                        for r in row..$len {
                            let g = if column.valid.value(r) {
                                index.get_or_insert($get(r), held)
                            } else {
                                index.get_or_insert_null()
                            };
                            numbers.push(g);
                        }
                    }
                }
            }
        }};
    }
    match &column.cells {
        Cells::Bool(bits) => assign_slice!(rows, |r| u64::from(bits.value(r))),
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = prim.as_slice::<f64>();
                assign_slice!(rows, |r| from_float(slice[r]));
            }
            PType::F32 => {
                let slice = prim.as_slice::<f32>();
                assign_slice!(rows, |r| from_float(f64::from(slice[r])));
            }
            PType::F16 => {
                let slice: &[f16] = prim.as_slice::<f16>();
                assign_slice!(rows, |r: usize| from_float(slice[r].to_f64()));
            }
            ptype if ptype.is_unsigned_int() => {
                match_each_unsigned_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    assign_slice!(rows, |r| slice[r] as u64);
                });
            }
            ptype => {
                match_each_signed_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    assign_slice!(rows, |r| from_signed(slice[r] as i64));
                });
            }
        },
        _ => return Err(atoms::internal()),
    }
    Ok(())
}

/// The groups of one part of the data, in the order in which their keys first appear.
struct Groups {
    index: Index,
    len: usize,
    keys: usize,
    /// The key columns of new groups for several keys. A single key is stored in `index`.
    key_rows: Vec<Vec<ArrayRef>>,
    key_dtypes: Vec<DType>,
    aggregates: Vec<Aggregate>,
    /// Estimated bytes held, and the limits on groups and bytes.
    held: u64,
    limits: (u64, u64),
    /// Where distinct values are added, if not here.
    inserts: Option<Inserts>,
}

/// Distinct values that other workers add to their groups while the next batches are numbered.
struct Inserts {
    watch: Arc<Watch>,
    budget: Arc<Budget>,
    /// Each keeps the columns of its batch until it is done.
    tasks: VecDeque<JoinHandle<Result<(), Atom>>>,
}

impl Inserts {
    /// Starts to add the `valid` values of a column. Returns false if they are too few for that,
    /// or if the state is another one.
    fn start(
        &mut self,
        state: &State,
        column: &Column,
        valid: &Mask,
        groups: &Arc<Vec<u32>>,
    ) -> bool {
        macro_rules! start {
            ($pairs:expr) => {{
                let (pairs, cells, groups) = ($pairs.clone(), column.cells.clone(), groups.clone());
                let valid = &column.valid & valid;
                let (watch, budget) = (self.watch.clone(), self.budget.clone());
                self.tasks.push_back(tokio::spawn(async move {
                    pairs.update(&cells, &valid, &groups, &watch, &budget)
                }));
            }};
        }
        if valid.true_count() < MANY_KEYS_ROWS {
            return false;
        }
        match state {
            State::DistinctFixed(DistinctFixed::Grouped(pairs)) => start!(pairs),
            State::DistinctBytes(DistinctBytes::Grouped(pairs)) => start!(pairs),
            _ => return false,
        }
        true
    }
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
        let single = keys == 0;
        let mut sample_owners: HashMap<(usize, Option<usize>), usize> = HashMap::new();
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
                let state = if operation == atoms::quantile()
                    && let Some((input_col, input_dtype)) = &input
                    && matches!(
                        input_dtype,
                        DType::Primitive(..) | DType::Decimal(..) | DType::Bool(_)
                    ) {
                    if let Some(&owner) = sample_owners.get(&(*input_col, filter)) {
                        State::SharedSamples(owner)
                    } else {
                        sample_owners.insert((*input_col, filter), index);
                        State::Samples(Vec::new())
                    }
                } else {
                    State::new(operation, input.as_ref().map(|(_, dtype)| dtype), single)
                        .map_err(|code| Refusal::Aggregate(code, index))?
                };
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
            [DType::Bool(_)] => Index::Fixed(FixedIndex::new(true)),
            [DType::Primitive(ptype, _)] => Index::Fixed(FixedIndex::new(ptype.is_int())),
            [DType::Extension(ext)] if matches!(ext.storage_dtype(), DType::Primitive(..)) => {
                let dense = matches!(ext.storage_dtype(), DType::Primitive(p, _) if p.is_int());
                Index::Fixed(FixedIndex::new(dense))
            }
            [DType::Utf8(_) | DType::Binary(_)] => Index::Bytes(BytesIndex::new(true)),
            _ => Index::Bytes(BytesIndex::new(false)),
        };
        let mut groups = Self {
            // Without keys there is one group, even for no rows.
            len: usize::from(single),
            index,
            keys,
            key_rows: Vec::new(),
            key_dtypes,
            aggregates,
            held: 0,
            limits,
            inserts: None,
        };
        groups.resize();
        Ok(groups)
    }

    /// Execution strategy for `scan_group`.
    fn parallel_mode(&self) -> ParallelMode {
        if self.keys == 0 {
            let mut has_distinct = false;
            for agg in &self.aggregates {
                if is_o1_order_insensitive(&agg.state) {
                    continue;
                }
                if matches!(
                    agg.state,
                    State::DistinctFixed(DistinctFixed::Single(_))
                        | State::DistinctBytes(DistinctBytes::Single(_))
                ) {
                    has_distinct = true;
                } else {
                    return ParallelMode::None;
                }
            }
            if has_distinct {
                ParallelMode::Distinct
            } else {
                ParallelMode::Reduce
            }
        } else {
            ParallelMode::Ordered
        }
    }

    fn resize(&mut self) {
        for aggregate in &mut self.aggregates {
            aggregate.state.resize(self.len);
        }
    }

    /// Computes the aggregates of a whole file from its footer. Returns false, and changes
    /// nothing, unless all of them are counts and extremes that it stores.
    fn read_footer(
        &mut self,
        plan: &Plan,
        file: &VortexFile,
        ctx: &mut ExecutionCtx,
    ) -> Result<bool, Atom> {
        if self.keys > 0 || !plan.is_whole() {
            return Ok(false);
        }
        let rows = file.row_count();
        if rows == 0 {
            return Ok(false);
        }
        enum Found {
            Count(u64),
            Extreme(usize, ArrayRef),
        }
        let mut found = Vec::with_capacity(self.aggregates.len());
        for aggregate in &self.aggregates {
            if aggregate.filter.is_some() {
                return Ok(false);
            }
            let Some((input, dtype)) = &aggregate.input else {
                found.push(Found::Count(rows));
                continue;
            };
            let operation = aggregate.operation;
            let extreme = operation == atoms::min() || operation == atoms::max();
            if !extreme && !matches!(aggregate.state, State::Count(_)) {
                return Ok(false);
            }
            let column = plan.stored_column(*input);
            let value = column.and_then(|name| crate::aggregate::stored(file, name, operation));
            found.push(match value {
                Some(value) if extreme => {
                    let Ok(value) = value.cast(dtype) else {
                        return Ok(false);
                    };
                    Found::Extreme(*input, ConstantArray::new(value, 1).into_array())
                }
                Some(nulls) if !extreme => {
                    let Ok(nulls) = u64::try_from(&nulls) else {
                        return Ok(false);
                    };
                    Found::Count(if operation == atoms::count() {
                        rows.checked_sub(nulls).ok_or_else(atoms::invalid_format)?
                    } else {
                        nulls
                    })
                }
                None if !extreme && column.is_some() && !dtype.is_nullable() => {
                    Found::Count(if operation == atoms::count() { rows } else { 0 })
                }
                _ => return Ok(false),
            });
        }
        for (aggregate, found) in self.aggregates.iter_mut().zip(found) {
            match found {
                Found::Count(count) => {
                    if let State::Count(counts) = &mut aggregate.state {
                        counts[0] = count;
                    }
                }
                // Read as a batch of one row, so that it gives what the rows would.
                Found::Extreme(input, value) => {
                    let mut columns: Vec<Option<Column>> = (0..input).map(|_| None).collect();
                    columns.push(Some(Column::read(value, ctx)?));
                    let inputs = Inputs {
                        columns: &columns,
                        arrays: &[],
                        masks: &[],
                        distinct: None,
                        compacted: &[],
                        rows: 1,
                    };
                    let held = aggregate.update(inputs, None, ctx)?;
                    self.held = self.held.saturating_add_signed(held);
                }
            }
        }
        self.check()?;
        Ok(true)
    }

    /// Numbers the groups of a batch, adding the new ones. Returns `None` for `Index::Single`.
    fn assign(
        &mut self,
        keys: &[ArrayRef],
        rows: usize,
        hashed: Option<&Hashed>,
        ctx: &mut ExecutionCtx,
    ) -> Result<Option<Vec<u32>>, Atom> {
        if matches!(self.index, Index::Single) {
            return Ok(None);
        }
        let mut firsts: Vec<u64> = Vec::new();
        let mut held = 0u64;
        let mut numbers = Vec::with_capacity(rows);
        let new_len = match &mut self.index {
            Index::Single => unreachable!(),
            Index::Fixed(index) => {
                let column = Column::read(keys[0].clone(), ctx)?;
                assign_fixed_column(index, &column, rows, &mut numbers, &mut held)?;
                index.order.len()
            }
            Index::Bytes(index) => {
                if let Some(batch) = hashed {
                    index.number(batch, &mut numbers, &mut firsts, &mut held)?;
                } else if !index.text {
                    // Alone, it is faster to look up each key when it is written.
                    let columns = columns(keys, ctx)?;
                    let mut key = Vec::new();
                    let mut last = 0;
                    for (row, changed) in changes(&columns, 0, rows).into_iter().enumerate() {
                        if changed {
                            encode(&columns, row, &mut key);
                            let len = index.len();
                            last = index.group(Some(&key), &mut held)?;
                            if index.len() > len {
                                firsts.push(row as u64);
                            }
                        }
                        numbers.push(last);
                    }
                } else {
                    let columns = Arc::new(columns(keys, ctx)?);
                    for start in (0..rows).step_by(LOOKUP_ROWS) {
                        let rows = LOOKUP_ROWS.min(rows - start);
                        let batch = Hashed::new(columns.clone(), index.text, start, rows)?;
                        index.number(&batch, &mut numbers, &mut firsts, &mut held)?;
                    }
                }
                index.len()
            }
        };
        self.grow(new_len, held)?;
        if !firsts.is_empty() && matches!(&self.index, Index::Bytes(index) if !index.text) {
            self.key_rows.push(copy_rows(keys, rows, firsts, ctx)?);
        }
        Ok(Some(numbers))
    }

    /// Makes room for new groups.
    fn grow(&mut self, new_len: usize, held: u64) -> Result<(), Atom> {
        let known = self.len;
        if new_len > known {
            let states: usize = self.aggregates.iter().map(|a| a.state.width()).sum();
            self.held += held + (states * (new_len - known)) as u64;
            self.len = new_len;
            self.check()?;
            self.resize();
        }
        Ok(())
    }

    fn check(&self) -> Result<(), Atom> {
        let (max_rows, max_bytes) = self.limits;
        if self.len as u64 > max_rows.min(u64::from(u32::MAX)) || self.held > max_bytes {
            return Err(atoms::resource_limit());
        }
        Ok(())
    }

    fn update(&mut self, batch: ArrayRef, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        let batch = self.needs().prepare(batch, ctx)?;
        self.apply(batch, &Watch::new(None), ctx)
    }

    /// What the aggregates read of each batch.
    fn needs(&self) -> Needs {
        let mut columns = Vec::new();
        for aggregate in &self.aggregates {
            if let Some((input, _)) = aggregate.input
                && !matches!(
                    aggregate.state,
                    State::Count(_) | State::Picked(_) | State::SharedSamples(_)
                )
                && !columns.contains(&input)
            {
                columns.push(input);
            }
        }
        let mut filters: Vec<usize> = self.aggregates.iter().filter_map(|a| a.filter).collect();
        filters.sort_unstable();
        filters.dedup();
        // Sums of floats are only merged if there are no texts and the like, as they always were.
        let integer = matches!(self.index, Index::Fixed(ref index) if index.dense_eligible)
            && self.aggregates.iter().all(|aggregate| {
                is_o1_order_insensitive(&aggregate.state)
                    && !matches!(aggregate.state, State::Bytes(_))
            });
        Needs {
            keys: self.keys,
            columns,
            filters,
            many: AtomicBool::new(false),
            partial: self
                .aggregates
                .iter()
                .map(|aggregate| {
                    let merged = is_o1_order_insensitive(&aggregate.state)
                        || matches!(aggregate.state, State::Picked(_));
                    self.keys > 0 && merged && (integer || !adds_floats(&aggregate.state))
                })
                .collect(),
            picked: self
                .aggregates
                .iter()
                .map(|aggregate| match (&aggregate.state, &aggregate.input) {
                    (State::Picked(picked), Some((input, _))) if self.keys > 0 => {
                        Some((*input, picked.settled.clone()))
                    }
                    _ => None,
                })
                .collect(),
            distinct: self
                .aggregates
                .iter()
                .map(|aggregate| {
                    let grouped = matches!(
                        aggregate.state,
                        State::DistinctFixed(DistinctFixed::Grouped(_))
                            | State::DistinctBytes(DistinctBytes::Grouped(_))
                    );
                    let (input, _) = aggregate.input.as_ref().filter(|_| grouped)?;
                    Some((*input, aggregate.filter))
                })
                .collect(),
            repeats: matches!(self.index, Index::Fixed(_)),
        }
    }

    /// Adds a batch. Batches have to come in the order of their rows.
    fn apply(
        &mut self,
        batch: Prepared,
        watch: &Watch,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        if batch.rows == 0 {
            return Ok(());
        }
        let keyed = batch.keyed();
        let groups = self.assign(&batch.keys, keyed, batch.hashed.as_deref(), ctx)?;
        self.add(batch, groups, watch, ctx)
    }

    /// Adds a batch that `lookups` got, after waiting for the groups of its keys. Returns the next
    /// part of `key_rows`, which another worker copies.
    async fn receive(
        &mut self,
        lookups: &mut Lookups,
        batch: Prepared,
        watch: &Watch,
        ctx: &mut ExecutionCtx,
    ) -> Result<Option<JoinHandle<Result<Vec<ArrayRef>, Atom>>>, Atom> {
        let (Index::Bytes(index), Some(hashed)) = (&mut self.index, &batch.hashed) else {
            return Err(atoms::internal());
        };
        let (mut numbers, mut firsts, mut held) = (Vec::new(), Vec::new(), 0);
        lookups
            .receive(index, hashed, &mut numbers, &mut firsts, &mut held)
            .await?;
        let (len, text) = (index.len(), index.text);
        self.grow(len, held)?;
        let copied = (!firsts.is_empty() && !text).then(|| {
            let (keys, rows) = (batch.keys.clone(), batch.keyed());
            let mut ctx = ctx.session().create_execution_ctx();
            tokio::spawn(async move { copy_rows(&keys, rows, firsts, &mut ctx) })
        });
        self.add(batch, Some(numbers), watch, ctx)?;
        Ok(copied)
    }

    /// Adds the values of a batch to the groups of its keys.
    fn add(
        &mut self,
        batch: Prepared,
        groups: Option<Vec<u32>>,
        watch: &Watch,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        let Prepared {
            rows,
            arrays,
            numbers,
            columns,
            masks,
            distinct,
            compacted,
            partial,
            ..
        } = batch;
        let mut partial = partial.unwrap_or_default();
        partial.resize_with(self.aggregates.len(), || None);
        let rest = partial.iter().any(Option::is_none);
        let mut merged = Vec::with_capacity(partial.len());
        for (aggregate, more) in self.aggregates.iter_mut().zip(partial) {
            merged.push(more.is_some());
            if let Some(more) = more {
                let groups = groups.as_deref().ok_or_else(atoms::internal)?;
                let held = aggregate.merge(more, groups, watch)?;
                self.held = self.held.saturating_add_signed(held);
            }
        }
        if !rest {
            return self.check();
        }
        let numbers = match (groups, numbers) {
            (Some(groups), Some(mut numbers)) => {
                for number in &mut numbers {
                    *number = groups[*number as usize];
                }
                Some(numbers)
            }
            (groups, _) => groups,
        };
        let numbers = numbers.map(Arc::new);
        for (place, aggregate) in self.aggregates.iter_mut().enumerate() {
            if merged[place] {
                continue;
            }
            let distinct = distinct.get(place).and_then(Option::as_ref);
            if let (Some(inserts), Some(numbers), Some(valid), Some((input, _))) =
                (&mut self.inserts, &numbers, distinct, &aggregate.input)
                && let Some(column) = &columns[*input]
                && inserts.start(&aggregate.state, column, valid, numbers)
            {
                continue;
            }
            let inputs = Inputs {
                columns: &columns,
                arrays: &arrays,
                masks: &masks,
                distinct,
                compacted: &compacted,
                rows,
            };
            let numbers = numbers.as_ref().map(|numbers| numbers.as_slice());
            let held = aggregate.update(inputs, numbers, ctx)?;
            self.held = self.held.saturating_add_signed(held);
        }
        self.check()
    }

    /// Waits until at most `left` of the inserts still run.
    async fn settle(&mut self, left: usize) -> Result<(), Atom> {
        let Some(inserts) = &mut self.inserts else {
            return Ok(());
        };
        inserts.budget.set_rest(self.held)?;
        while inserts.tasks.len() > left
            && let Some(task) = inserts.tasks.pop_front()
        {
            task.await.map_err(|_| atoms::internal())??;
        }
        if left == 0 {
            self.held = self.held.saturating_add(inserts.budget.held());
            self.inserts = None;
            self.check()?;
        }
        Ok(())
    }

    /// Adds the groups of a later part of the data.
    fn merge(
        &mut self,
        mut other: Self,
        watch: &Watch,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        let mut held = 0u64;
        let (numbers, len) = match (&mut self.index, &other.index) {
            (Index::Single, Index::Single) => (vec![0], 1),
            (Index::Fixed(into), Index::Fixed(from)) => {
                let numbers = into.merge_groups(&from.order, watch, &mut held)?;
                (numbers, into.order.len())
            }
            (Index::Bytes(into), Index::Bytes(from)) => {
                let numbers = into.merge_groups(from, watch, &mut held)?;
                (numbers, into.len())
            }
            _ => return Err(atoms::internal()),
        };
        let known = self.len;
        self.grow(len, held)?;
        // Several keys have the rows of their new groups copied.
        let mut start = 0;
        let mut batches = Vec::with_capacity(other.key_rows.len());
        for keys in std::mem::take(&mut other.key_rows) {
            let end = start + keys[0].len();
            batches.push((keys, &numbers[start..end]));
            start = end;
        }
        let session = ctx.session().clone();
        let copied = parallel::each(
            parallel::threads(start),
            batches,
            |(keys, groups): (Vec<ArrayRef>, &[u32])| {
                watch.check()?;
                let new = groups.iter().enumerate();
                let new = new.filter(|(_, group)| **group as usize >= known);
                let new: Vec<u64> = new.map(|(row, _)| row as u64).collect();
                if new.len() == groups.len() || new.is_empty() {
                    return Ok((!new.is_empty()).then_some(keys));
                }
                let mut ctx = session.create_execution_ctx();
                copy_rows(&keys, groups.len(), new, &mut ctx).map(Some)
            },
        )?;
        self.key_rows.extend(copied.into_iter().flatten());
        for (aggregate, more) in self.aggregates.iter_mut().zip(other.aggregates) {
            watch.check()?;
            let held = aggregate.merge(more, &numbers, watch)?;
            self.held = self.held.saturating_add_signed(held);
        }
        self.check()
    }

    fn finish(
        self,
        names: Vec<String>,
        watch: &Watch,
        ctx: &mut ExecutionCtx,
    ) -> Result<ArrayRef, Atom> {
        let len = self.len;
        let mut columns = Vec::with_capacity(names.len());
        match self.index {
            Index::Single => {}
            Index::Fixed(index) => {
                watch.check()?;
                columns.push(build_fixed_column(&index.order, &self.key_dtypes[0])?);
            }
            Index::Bytes(index) if index.text => {
                watch.check()?;
                columns.push(index.into_column(self.key_dtypes[0].clone()));
            }
            Index::Bytes(_) => {
                for (key, dtype) in self.key_dtypes.into_iter().enumerate() {
                    watch.check()?;
                    let parts: Vec<_> =
                        self.key_rows.iter().map(|keys| keys[key].clone()).collect();
                    let column = ChunkedArray::try_new(parts, dtype).map_err(read_error)?;
                    // The parts hold nothing else, so joining them leaves nothing to compact.
                    columns.push(decoded(&column.into_array(), ctx)?);
                }
            }
        }

        // Group shared quantile aggregates so each sample vector is partitioned once with
        // sorted shares on shrinking sub-slices.
        let num_aggs = self.aggregates.len();
        let mut shared_map: Vec<Vec<(usize, f64)>> = vec![Vec::new(); num_aggs];
        for (idx, agg) in self.aggregates.iter().enumerate() {
            if let State::SharedSamples(owner) = agg.state {
                shared_map[owner].push((idx, agg.share));
            }
        }
        let mut finished: Vec<Option<ArrayRef>> = vec![None; num_aggs];
        for (idx, aggregate) in self.aggregates.into_iter().enumerate() {
            watch.check()?;
            if matches!(aggregate.state, State::SharedSamples(_)) {
                continue;
            }
            let dependents = std::mem::take(&mut shared_map[idx]);
            if !dependents.is_empty()
                && let State::Samples(sample_groups) = aggregate.state
            {
                let mut targets: Vec<(usize, f64)> = Vec::with_capacity(1 + dependents.len());
                targets.push((idx, aggregate.share));
                targets.extend(dependents);
                let k = targets.len();
                let mut sorted_shares: Vec<(usize, f64)> = targets
                    .iter()
                    .enumerate()
                    .map(|(slot, &(_, share))| (slot, share))
                    .collect();
                sorted_shares.sort_by(|a, b| cmp_f64(&a.1, &b.1));

                let mut vals: Vec<Vec<f64>> = (0..k)
                    .map(|_| Vec::with_capacity(sample_groups.len()))
                    .collect();
                let mut valids: Vec<BitBufferMut> = (0..k)
                    .map(|_| BitBufferMut::with_capacity(sample_groups.len()))
                    .collect();
                let mut row_out = vec![None; k];
                for mut group_samples in sample_groups {
                    quantiles_multi(&mut group_samples, &sorted_shares, &mut row_out);
                    for slot in 0..k {
                        match row_out[slot] {
                            Some(v) => {
                                vals[slot].push(v);
                                valids[slot].append(true);
                            }
                            None => {
                                vals[slot].push(0.0f64);
                                valids[slot].append(false);
                            }
                        }
                    }
                }
                for (slot, (agg_idx, _)) in targets.into_iter().enumerate() {
                    let values = std::mem::take(&mut vals[slot]);
                    let valid = std::mem::replace(&mut valids[slot], BitBufferMut::empty());
                    finished[agg_idx] = Some(
                        PrimitiveArray::new(
                            Buffer::from(values),
                            Validity::from_bit_buffer(valid.freeze(), Nullability::Nullable),
                        )
                        .into_array(),
                    );
                }
                continue;
            }
            finished[idx] = Some(aggregate.finish(ctx)?);
        }
        for col in finished {
            columns.push(col.ok_or_else(atoms::internal)?);
        }
        let names = FieldNames::from_iter(names.iter().map(String::as_str));
        StructArray::try_new(names, columns, len, Validity::NonNullable)
            .map(IntoArray::into_array)
            .map_err(read_error)
    }
}

/// Copies some rows of the keys of a batch.
fn copy_rows(
    keys: &[ArrayRef],
    rows: usize,
    chosen: Vec<u64>,
    ctx: &mut ExecutionCtx,
) -> Result<Vec<ArrayRef>, Atom> {
    let chosen = if rows <= u32::MAX as usize {
        row_indices_u32(chosen.into_iter().map(|r| r as u32).collect())
    } else {
        row_indices(chosen)
    };
    keys.iter()
        .map(|key| compact(key.take(chosen.clone())?, ctx))
        .collect::<Result<Vec<_>, _>>()
        .map_err(read_error)
}

/// The columns that some aggregates read, and what to do with the keys.
struct Needs {
    keys: usize,
    columns: Vec<usize>,
    filters: Vec<usize>,
    /// Whether a batch had so many keys that numbering its rows on their own did not help.
    many: AtomicBool,
    /// Which aggregates can be computed for each batch and merged. The last digits of a sum of
    /// floats could change, so those are only merged for one integer key.
    partial: Vec<bool>,
    /// The input of each aggregate that picks values of groups, and whether it has most of them.
    picked: Vec<Option<(usize, Arc<AtomicBool>)>>,
    /// The input and the condition of each aggregate that counts distinct values of groups.
    distinct: Vec<Option<(usize, Option<usize>)>>,
    /// Whether to number the rows of batches with many keys too, if the keys often repeat.
    repeats: bool,
}

/// A decoded batch, with everything done that does not depend on the batches before it.
struct Prepared {
    rows: usize,
    arrays: Vec<ArrayRef>,
    /// The keys of each number in `numbers`, or of each row without those.
    keys: Vec<ArrayRef>,
    numbers: Option<Vec<u32>>,
    // Columns that several aggregates read are decoded once.
    columns: Vec<Option<Column>>,
    masks: Vec<Option<Mask>>,
    /// Whether a key can have several numbers.
    repeated: bool,
    /// The rows for each aggregate that counts distinct values, without most repeated ones.
    distinct: Vec<Option<Mask>>,
    /// Which of the arrays are decoded and keep no other memory alive.
    compacted: Vec<bool>,
    /// Some of the aggregates for each number. The others read `columns`.
    partial: Option<Vec<Option<Aggregate>>>,
    /// `keys`, ready to be looked up by several workers.
    hashed: Option<Arc<Hashed>>,
}

fn decoded(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
    let canonical = array.clone().execute::<Canonical>(ctx);
    Ok(canonical.map_err(read_error)?.into_array())
}

fn columns(keys: &[ArrayRef], ctx: &mut ExecutionCtx) -> Result<Vec<Column>, Atom> {
    let keys = keys.iter();
    keys.map(|key| Column::read(key.clone(), ctx)).collect()
}

impl Needs {
    fn prepare(&self, batch: ArrayRef, ctx: &mut ExecutionCtx) -> Result<Prepared, Atom> {
        let rows = batch.len();
        let arrays = if rows == 0 {
            Vec::new()
        } else {
            fields(batch, ctx)?
        };
        let mut columns: Vec<Option<Column>> = arrays.iter().map(|_| None).collect();
        let mut masks: Vec<Option<Mask>> = arrays.iter().map(|_| None).collect();
        let mut prepared = Prepared {
            rows,
            keys: arrays.iter().take(self.keys).cloned().collect(),
            arrays,
            numbers: None,
            columns: Vec::new(),
            masks: Vec::new(),
            repeated: false,
            distinct: Vec::new(),
            compacted: Vec::new(),
            partial: None,
            hashed: None,
        };
        if rows == 0 {
            return Ok(prepared);
        }
        for &input in &self.columns {
            // Without keys, only the values of dictionaries are read.
            if self.keys == 0 && text_dictionaries(&prepared.arrays[input]).is_some() {
                continue;
            }
            columns[input] = Some(Column::read(prepared.arrays[input].clone(), ctx)?);
        }
        for &filter in &self.filters {
            let bits = prepared.arrays[filter].clone().execute::<BoolArray>(ctx);
            let mask = bits.and_then(|bits| bits.to_mask_fill_null_false(ctx));
            masks[filter] = Some(mask.map_err(read_error)?);
        }
        // Last, so that the keys are still in the cache when their groups are looked up.
        for key in &mut prepared.keys {
            // Both the numbers and the groups read the keys. Dictionaries are read as they are.
            if !key.is::<Dict>() {
                *key = decoded(key, ctx)?;
            }
        }
        if self.keys > 0 {
            let numbered = if self.many.load(AtomicOrdering::Relaxed) {
                None
            } else {
                let numbered = number(&prepared.keys, rows, ctx)?;
                // A few rows say little about the next batches.
                if numbered.is_none() && rows >= MANY_KEYS_ROWS {
                    self.many.store(true, AtomicOrdering::Relaxed);
                }
                numbered
            };
            let numbered = match numbered {
                None if self.repeats => {
                    let keys = self::columns(&prepared.keys, ctx)?;
                    let repeats = repeats(&keys, false, rows)?;
                    prepared.repeated = repeats.is_some();
                    repeats.map(
                        |Repeats {
                             numbers, firsts, ..
                         }| Numbered { numbers, firsts },
                    )
                }
                numbered => numbered,
            };
            if let Some(Numbered { numbers, firsts }) = numbered {
                let firsts = row_indices_u32(firsts);
                for key in &mut prepared.keys {
                    let first = key.take(firsts.clone());
                    *key = first
                        .and_then(|key| compact(key, ctx))
                        .map_err(read_error)?;
                }
                prepared.numbers = Some(numbers);
            } else {
                for key in &mut prepared.keys {
                    if key.is::<Dict>() {
                        *key = decoded(key, ctx)?;
                    }
                }
            }
        }
        if self.distinct.iter().any(Option::is_some) {
            let keys = match &prepared.numbers {
                Some(numbers) => vec![Column {
                    cells: Cells::Primitive(PrimitiveArray::new(
                        Buffer::copy_from(numbers),
                        Validity::NonNullable,
                    )),
                    valid: Mask::new_true(rows),
                }],
                None => self::columns(&prepared.keys, ctx)?,
            };
            for distinct in &self.distinct {
                let Some((input, filter)) = *distinct else {
                    prepared.distinct.push(None);
                    continue;
                };
                let column = columns[input].as_ref().ok_or_else(atoms::internal)?;
                let valid = match filter {
                    Some(filter) => {
                        &column.valid & masks[filter].as_ref().ok_or_else(atoms::internal)?
                    }
                    None => column.valid.clone(),
                };
                let mut both = keys.clone();
                both.push(column.clone());
                prepared
                    .distinct
                    .push(Some(without_repeats(&both, false, &valid)?));
            }
        }
        if prepared.numbers.is_none() {
            // Every batch then adds many values, unless they are first ones that are known.
            prepared.compacted = vec![false; prepared.arrays.len()];
            for (input, settled) in self.picked.iter().flatten() {
                if !settled.load(AtomicOrdering::Relaxed) && !prepared.compacted[*input] {
                    let array = &mut prepared.arrays[*input];
                    *array = compact(array.clone(), ctx).map_err(read_error)?;
                    prepared.compacted[*input] = true;
                }
            }
        }
        prepared.columns = columns;
        prepared.masks = masks;
        Ok(prepared)
    }

    /// Which aggregates are worth computing for a batch on its own.
    fn mergeable(&self) -> Vec<bool> {
        let settled = |picked: &Option<(usize, Arc<AtomicBool>)>| {
            let settled = picked.as_ref().map(|(_, settled)| settled);
            settled.is_some_and(|settled| settled.load(AtomicOrdering::Relaxed))
        };
        let partial = self.partial.iter().zip(&self.picked);
        partial
            .map(|(&partial, picked)| partial && !settled(picked))
            .collect()
    }
}

impl Prepared {
    /// The number of keys to look up.
    fn keyed(&self) -> usize {
        self.keys.first().map_or(self.rows, ArrayRef::len)
    }

    fn hash(&mut self, text: bool, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        if self.rows > 0 {
            let keys = Arc::new(columns(&self.keys, ctx)?);
            self.hashed = Some(Arc::new(Hashed::new(keys, text, 0, self.keyed())?));
        }
        Ok(())
    }

    /// Computes those of the `aggregates` that can be merged for each number of the batch.
    fn aggregate(
        &mut self,
        aggregates: Vec<Aggregate>,
        mergeable: &[bool],
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        let count = self.keys.first().map_or(0, ArrayRef::len);
        let numbers = self.numbers.as_deref();
        let mut partial = Vec::with_capacity(aggregates.len());
        for (mut aggregate, &mergeable) in aggregates.into_iter().zip(mergeable) {
            // Batches with few keys always had their floats merged. The others keep their order.
            if !mergeable || (self.repeated && adds_floats(&aggregate.state)) {
                partial.push(None);
                continue;
            }
            aggregate.state.resize(count);
            let inputs = Inputs {
                columns: &self.columns,
                arrays: &self.arrays,
                masks: &self.masks,
                distinct: None,
                compacted: &[],
                rows: self.rows,
            };
            aggregate.update(inputs, numbers, ctx)?;
            partial.push(Some(aggregate));
        }
        if partial.iter().all(Option::is_some) {
            // The columns are not needed any more, and batches wait for the ones before them.
            self.columns = Vec::new();
            self.arrays = Vec::new();
            self.numbers = None;
        }
        self.partial = Some(partial);
        Ok(())
    }
}

/// Something that a later step uses up, with its share of the runtime counters.
pub struct Slot<T>(Mutex<Option<(T, stats::Tracked)>>);

impl<T> Slot<T> {
    pub fn new(value: T, bytes: u64) -> Self {
        Self(Mutex::new(Some((value, stats::Tracked::array(bytes)))))
    }

    pub fn take(&self) -> Result<T, Atom> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .map(|(value, _)| value)
            .ok_or_else(atoms::closed)
    }

    /// Changes the value in place, or drops it when that fails half way.
    pub fn update(
        &self,
        size: impl Fn(&T) -> u64,
        change: impl FnOnce(&mut T) -> Result<(), Atom>,
    ) -> Result<(), Atom> {
        let mut slot = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (mut value, _tracked) = slot.take().ok_or_else(atoms::closed)?;
        change(&mut value)?;
        let bytes = size(&value);
        *slot = Some((value, stats::Tracked::array(bytes)));
        Ok(())
    }
}

/// The groups of one file, until they are merged with those of the others.
struct Partial(Slot<Groups>);

#[rustler::resource_impl]
impl Resource for Partial {}

impl Partial {
    fn new(groups: Groups) -> ResourceArc<Self> {
        let held = groups.held;
        ResourceArc::new(Self(Slot::new(groups, held)))
    }
}

/// How to get the aggregates that were asked for from fewer that were read.
struct Derived(Vec<(usize, Option<i128>)>);

impl Derived {
    /// Returns a plan and aggregates that read each `x` once for sums of `x + 1`, `x + 2` and so
    /// on, or `None` if there are no such sums.
    fn new(
        plan: &Plan,
        file: &VortexFile,
        keys: usize,
        aggregates: &[Spec],
    ) -> Option<(ResourceArc<Plan>, Vec<Spec>, Self)> {
        let adds = |spec: &Spec| spec.0 == atoms::sum() || spec.0 == atoms::mean();
        // A field that anything else reads has to be computed anyway.
        let mut only_added = vec![true; plan.fields().len()];
        for spec in aggregates {
            for field in [spec.1.filter(|_| !adds(spec)), spec.2]
                .into_iter()
                .flatten()
            {
                *only_added.get_mut(field)? = false;
            }
        }
        let parts = plan.fields().iter().enumerate().map(|(index, field)| {
            let split = index >= keys && only_added[index];
            split.then(|| sums::split(field, file)).flatten()
        });
        let parts: Vec<_> = parts.collect();
        if parts.iter().all(Option::is_none) {
            return None;
        }
        // The other fields keep their order, with the keys first. Then comes each `x` that is not
        // one of them.
        let mut fields: Vec<BoundExpression> = Vec::new();
        let mut places = HashMap::new();
        let mut read = vec![(0, 0); parts.len()];
        for (index, field) in plan.fields().iter().enumerate() {
            if parts[index].is_none() {
                read[index].0 = fields.len();
                places.entry(field.clone()).or_insert(fields.len());
                fields.push(field.clone());
            }
        }
        for (index, part) in parts.into_iter().enumerate() {
            if let Some((field, added)) = part {
                let place = *places.entry(field).or_insert_with_key(|field| {
                    fields.push(field.clone());
                    fields.len() - 1
                });
                read[index] = (place, added);
            }
        }

        let mut specs: Vec<Spec> = Vec::new();
        let mut known = HashMap::new();
        let mut derived = Vec::with_capacity(aggregates.len());
        for spec @ &(operation, input, filter, share) in aggregates {
            let input = input.map(|input| read[input]);
            let filter = filter.map(|filter| read[filter].0);
            let integers = input.filter(|&(place, _)| adds(spec) && fields[place].dtype().is_int());
            derived.push(if let Some((place, added)) = integers {
                let from = *known.entry((place, filter)).or_insert_with(|| {
                    specs.push((atoms::sum(), Some(place), filter, None));
                    specs.len() - 1
                });
                (from, Some(added))
            } else {
                specs.push((operation, input.map(|(place, _)| place), filter, share));
                (specs.len() - 1, None)
            });
        }
        Some((plan.with_fields(fields), specs, Self(derived)))
    }

    /// Moves what was `read` to the aggregates that were `asked` for.
    fn finish(self, mut read: Groups, asked: Groups) -> Result<Groups, Atom> {
        let width =
            |groups: &Groups| -> usize { groups.aggregates.iter().map(|a| a.state.width()).sum() };
        let more = width(&asked).saturating_sub(width(&read));
        if read.keys > 0 {
            read.held = read.held.saturating_add((more * read.len) as u64);
        }
        read.check()?;
        let mut aggregates = asked.aggregates;
        for (aggregate, (from, added)) in aggregates.iter_mut().zip(self.0) {
            let state = &mut read.aggregates[from].state;
            aggregate.state = match (added, state, &aggregate.state) {
                // The index of the aggregate that holds the numbers is that of this list.
                (_, _, &State::SharedSamples(owner)) => State::SharedSamples(owner),
                (Some(added), State::Integers(sums), _) => {
                    let sums = sums.iter().map(|&sum| {
                        let mut sum = sum;
                        sum.add_many(added * i128::from(sum.count), 0);
                        sum
                    });
                    State::Integers(sums.collect())
                }
                (None, state, _) => std::mem::replace(state, State::Count(Vec::new())),
                _ => return Err(atoms::internal()),
            };
        }
        read.aggregates = aggregates;
        Ok(read)
    }
}

enum ParallelMode {
    None,
    Reduce,
    Distinct,
    /// Workers decode the batches and number their keys. The groups take them in order.
    Ordered,
}

fn adds_floats(state: &State) -> bool {
    matches!(state, State::Floats(_) | State::Moments(_))
}

fn is_o1_order_insensitive(state: &State) -> bool {
    matches!(
        state,
        State::Count(_)
            | State::Integers(_)
            | State::Floats(_)
            | State::Decimals(..)
            | State::Fixed(_)
            | State::Wide(_)
            | State::Bytes(_)
            | State::Moments(_)
    )
}

/// The dictionary of a column, if there is one that is not longer than the column.
fn dictionary(array: &ArrayRef) -> Option<ArrayView<'_, Dict>> {
    let dict = array.as_opt::<Dict>();
    dict.filter(|dict| dict.values().len() <= array.len())
}

/// The same for a column that a distinct count reads, if it is worth reading for its type.
fn distinct_dictionary<'a>(
    array: &'a ArrayRef,
    spec: &DistinctTaskSpec,
) -> Option<ArrayView<'a, Dict>> {
    dictionary(array).filter(|_| matches!(spec.target, SharedDistinct::Bytes(_)))
}

/// The parts of a column of text or bytes, if any of them has a dictionary.
fn text_dictionaries(array: &ArrayRef) -> Option<Vec<ArrayRef>> {
    if !matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_)) {
        return None;
    }
    if dictionary(array).is_some() {
        return Some(vec![array.clone()]);
    }
    let chunked = array.as_opt::<Chunked>()?;
    let chunks = ChunkedArraySlotsExt::chunks(chunked);
    let coded = chunks.iter().any(|chunk| dictionary(chunk).is_some());
    coded.then(|| chunks.iter().map(|chunk| (*chunk).clone()).collect())
}

/// The values of a dictionary that some of the `chosen` rows have.
fn used_values(
    dict: &ArrayView<'_, Dict>,
    chosen: Option<&Mask>,
    ctx: &mut ExecutionCtx,
) -> Result<Mask, Atom> {
    let codes = Column::read(dict.codes().clone(), ctx)?;
    let valid = match chosen {
        Some(chosen) => &codes.valid & chosen,
        None => codes.valid.clone(),
    };
    let Cells::Primitive(codes) = &codes.cells else {
        return Err(atoms::internal());
    };
    let mut used = vec![false; dict.values().len()];
    match_each_integer_ptype!(codes.ptype(), |T| {
        let codes = codes.as_slice::<T>();
        if valid.all_true() {
            for &code in codes {
                *used
                    .get_mut(code as usize)
                    .ok_or_else(atoms::invalid_format)? = true;
            }
        } else if let AllOr::Some(rows) = valid.bit_buffer() {
            for row in rows.set_indices() {
                *used
                    .get_mut(codes[row] as usize)
                    .ok_or_else(atoms::invalid_format)? = true;
            }
        }
    });
    Ok(Mask::from_iter(used))
}

/// Numbers the rows by their values in some columns, if these often repeat.
fn repeats(columns: &[Column], text: bool, rows: usize) -> Result<Option<Repeats>, Atom> {
    // Looking for them takes as long as adding the values, so some rows show whether it helps.
    let sample = rows.min(REPEATS_SAMPLE);
    if Repeats::new(columns, text, 0, sample)?.firsts.len() > sample / 2 {
        return Ok(None);
    }
    Repeats::new(columns, text, 0, rows).map(Some)
}

/// The `valid` rows without most of those with the same values in some columns as another one.
fn without_repeats(columns: &[Column], text: bool, valid: &Mask) -> Result<Mask, Atom> {
    let Some(repeats) = repeats(columns, text, valid.len())? else {
        return Ok(valid.clone());
    };
    // The first row of a value may not be a valid one, while a later one is.
    let mut seen = vec![false; repeats.firsts.len()];
    let all = valid.all_true();
    Ok(Mask::from_iter(repeats.numbers.iter().enumerate().map(
        |(row, &number)| {
            (all || valid.value(row)) && !std::mem::replace(&mut seen[number as usize], true)
        },
    )))
}

enum SharedDistinct {
    Fixed(Arc<[Mutex<HashTable<u64>>; DISTINCT_SHARDS]>),
    Bytes(Arc<[Mutex<BytesShard>; DISTINCT_SHARDS]>),
}

struct DistinctTaskSpec {
    agg_index: usize,
    input: usize,
    filter: Option<usize>,
    target: SharedDistinct,
}

struct O1Template {
    agg_index: usize,
    operation: Atom,
    input: Option<(usize, DType)>,
    filter: Option<usize>,
    share: f64,
    needs_column: bool,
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
    let mut groups = Groups::new(plan.dtype(), keys, aggregates.clone(), limits)?;
    let mode = groups.parallel_mode();
    request::submit_watched(env, owner, timeout, |watch| async move {
        let watch = Arc::new(watch);
        let workers = tokio::runtime::Handle::current()
            .metrics()
            .num_workers()
            .max(1);
        if groups.read_footer(&plan, &lease, &mut lease.session().create_execution_ctx())? {
            return Ok(Partial::new(groups));
        }
        // From here on, only what is read is another plan. `derived` gives what was asked for.
        let (plan, aggregates, derived) = match Derived::new(&plan, &lease, keys, &aggregates) {
            Some((plan, aggregates, derived)) => {
                let read = Groups::new(plan.dtype(), keys, aggregates.clone(), limits)
                    .map_err(Refusal::code)?;
                let asked = std::mem::replace(&mut groups, read);
                (plan, aggregates, Some((derived, asked)))
            }
            None => (plan, aggregates, None),
        };
        match mode {
            ParallelMode::Reduce if workers > 1 => {
                let dtype = plan.dtype().clone();
                let stream = plan.stream(&lease, false, Some(workers))?;
                let session = lease.session().clone();
                let specs = Arc::new(aggregates);
                let watch_map = watch.clone();
                let mut partials = stream
                    .map(move |batch| {
                        let session = session.clone();
                        let dtype = dtype.clone();
                        let specs = specs.clone();
                        let watch = watch_map.clone();
                        async move {
                            let batch = batch.map_err(read_error)?;
                            tokio::spawn(async move {
                                watch.check()?;
                                let mut part = Groups::new(&dtype, 0, (*specs).clone(), limits)
                                    .map_err(Refusal::code)?;
                                let mut ctx = session.create_execution_ctx();
                                part.update(batch, &mut ctx)?;
                                Ok::<Groups, Atom>(part)
                            })
                            .await
                            .map_err(|_| atoms::internal())?
                        }
                    })
                    .buffered(workers);
                let mut ctx = lease.session().create_execution_ctx();
                while let Some(partial) = partials.next().await {
                    watch.begin(Fault::SlowBatch)?;
                    let part = partial?;
                    groups.merge(part, &watch, &mut ctx)?;
                }
            }
            ParallelMode::Distinct if workers > 1 => {
                let mut distinct_specs = Vec::new();
                let mut o1_templates = Vec::new();
                for (agg_index, agg) in groups.aggregates.iter_mut().enumerate() {
                    match &mut agg.state {
                        State::DistinctFixed(DistinctFixed::Single(sharded)) => {
                            let (input, _) = agg.input.as_ref().ok_or_else(atoms::internal)?;
                            let owned = std::mem::replace(sharded, ShardedFixed::new());
                            let shards = (*owned.shards).map(Mutex::new);
                            distinct_specs.push(DistinctTaskSpec {
                                agg_index,
                                input: *input,
                                filter: agg.filter,
                                target: SharedDistinct::Fixed(Arc::new(shards)),
                            });
                        }
                        State::DistinctBytes(DistinctBytes::Single(sharded)) => {
                            let (input, _) = agg.input.as_ref().ok_or_else(atoms::internal)?;
                            let owned = std::mem::replace(sharded, ShardedBytes::new());
                            let shards = (*owned.shards).map(Mutex::new);
                            distinct_specs.push(DistinctTaskSpec {
                                agg_index,
                                input: *input,
                                filter: agg.filter,
                                target: SharedDistinct::Bytes(Arc::new(shards)),
                            });
                        }
                        _ => {
                            o1_templates.push(O1Template {
                                agg_index,
                                operation: agg.operation,
                                input: agg.input.clone(),
                                filter: agg.filter,
                                share: agg.share,
                                needs_column: !matches!(agg.state, State::Count(_)),
                            });
                        }
                    }
                }
                let distinct_specs = Arc::new(distinct_specs);
                let o1_templates = Arc::new(o1_templates);
                let shared_held = Arc::new(AtomicI64::new(0));
                let failed = Arc::new(AtomicBool::new(false));
                let (max_rows, max_bytes) = limits;
                let stream = plan.stream(&lease, false, Some(workers))?;
                let session = lease.session().clone();
                let watch_map = watch.clone();
                let distinct_map = distinct_specs.clone();
                let o1_map = o1_templates.clone();
                let held_map = shared_held.clone();
                let failed_map = failed.clone();
                let mut next_batch_id = 0usize;
                let mut partials = stream
                    .map(move |batch| {
                        let batch_id = next_batch_id;
                        next_batch_id = next_batch_id.wrapping_add(1);
                        let session = session.clone();
                        let watch = watch_map.clone();
                        let distinct_specs = distinct_map.clone();
                        let o1_templates = o1_map.clone();
                        let shared_held = held_map.clone();
                        let failed = failed_map.clone();
                        async move {
                            let batch = batch.map_err(read_error)?;
                            tokio::spawn(async move {
                                watch.check()?;
                                let rows = batch.len();
                                if rows == 0 {
                                    return Ok::<(bool, Option<Vec<Aggregate>>), Atom>((
                                        false, None,
                                    ));
                                }
                                if 1u64 > max_rows.min(u64::from(u32::MAX)) {
                                    failed.store(true, AtomicOrdering::Relaxed);
                                    return Err(atoms::resource_limit());
                                }
                                if failed.load(AtomicOrdering::Relaxed) {
                                    return Ok((true, None));
                                }
                                let mut ctx = session.create_execution_ctx();
                                let arrays = fields(batch, &mut ctx)?;
                                let mut columns: Vec<Option<Column>> =
                                    arrays.iter().map(|_| None).collect();
                                for spec in distinct_specs.iter() {
                                    if columns[spec.input].is_none()
                                        && distinct_dictionary(&arrays[spec.input], spec).is_none()
                                    {
                                        columns[spec.input] = Some(Column::read(
                                            arrays[spec.input].clone(),
                                            &mut ctx,
                                        )?);
                                    }
                                }
                                for tmpl in o1_templates.iter() {
                                    if tmpl.needs_column
                                        && let Some((input, _)) = &tmpl.input
                                        && columns[*input].is_none()
                                        && text_dictionaries(&arrays[*input]).is_none()
                                    {
                                        columns[*input] =
                                            Some(Column::read(arrays[*input].clone(), &mut ctx)?);
                                    }
                                }
                                let mut masks: Vec<Option<Mask>> =
                                    arrays.iter().map(|_| None).collect();
                                for filter in distinct_specs
                                    .iter()
                                    .filter_map(|s| s.filter)
                                    .chain(o1_templates.iter().filter_map(|t| t.filter))
                                {
                                    if masks[filter].is_none() {
                                        let bits =
                                            arrays[filter].clone().execute::<BoolArray>(&mut ctx);
                                        let mask = bits.and_then(|bits| {
                                            bits.to_mask_fill_null_false(&mut ctx)
                                        });
                                        masks[filter] = Some(mask.map_err(read_error)?);
                                    }
                                }
                                for spec in distinct_specs.iter() {
                                    let chosen = match spec.filter {
                                        Some(f) => {
                                            Some(masks[f].as_ref().ok_or_else(atoms::internal)?)
                                        }
                                        None => None,
                                    };
                                    let array = &arrays[spec.input];
                                    let values;
                                    let (column, valid) = if let Some(dict) =
                                        distinct_dictionary(array, spec)
                                    {
                                        let used = used_values(&dict, chosen, &mut ctx)?;
                                        values = Column::read(dict.values().clone(), &mut ctx)?;
                                        let valid = &values.valid & &used;
                                        (&values, valid)
                                    } else {
                                        let column = columns[spec.input]
                                            .as_ref()
                                            .ok_or_else(atoms::internal)?;
                                        let valid = match chosen {
                                            Some(mask) => &column.valid & mask,
                                            None => column.valid.clone(),
                                        };
                                        match &spec.target {
                                            SharedDistinct::Bytes(_) => {
                                                let text = matches!(column.cells, Cells::Bytes(_));
                                                let one = std::slice::from_ref(column);
                                                (column, without_repeats(one, text, &valid)?)
                                            }
                                            SharedDistinct::Fixed(_) => (column, valid),
                                        }
                                    };
                                    let (valid, rows) = (&valid, valid.len());
                                    match &spec.target {
                                        SharedDistinct::Fixed(shards) => {
                                            update_sharded_fixed_parallel(
                                                shards,
                                                &column.cells,
                                                valid,
                                                rows,
                                                batch_id,
                                                &watch,
                                                &shared_held,
                                                max_bytes,
                                                &failed,
                                            )?;
                                        }
                                        SharedDistinct::Bytes(shards) => {
                                            update_sharded_bytes_parallel(
                                                shards,
                                                &column.cells,
                                                valid,
                                                rows,
                                                batch_id,
                                                &watch,
                                                &shared_held,
                                                max_bytes,
                                                &failed,
                                            )?;
                                        }
                                    }
                                }
                                if o1_templates.is_empty() || failed.load(AtomicOrdering::Relaxed) {
                                    return Ok((true, None));
                                }
                                let mut o1_aggs = Vec::with_capacity(o1_templates.len());
                                for tmpl in o1_templates.iter() {
                                    let mut state = State::new(
                                        tmpl.operation,
                                        tmpl.input.as_ref().map(|(_, dt)| dt),
                                        true,
                                    )?;
                                    state.resize(1);
                                    let mut agg = Aggregate {
                                        operation: tmpl.operation,
                                        input: tmpl.input.clone(),
                                        filter: tmpl.filter,
                                        share: tmpl.share,
                                        state,
                                    };
                                    let inputs = Inputs {
                                        columns: &columns,
                                        arrays: &arrays,
                                        masks: &masks,
                                        distinct: None,
                                        compacted: &[],
                                        rows,
                                    };
                                    agg.update(inputs, None, &mut ctx)?;
                                    o1_aggs.push(agg);
                                }
                                Ok((true, Some(o1_aggs)))
                            })
                            .await
                            .map_err(|_| atoms::internal())?
                        }
                    })
                    .buffer_unordered(workers);
                let mut saw_non_empty = false;
                while let Some(res) = partials.next().await {
                    watch.begin(Fault::SlowBatch)?;
                    let (non_empty, o1_aggs) = res?;
                    saw_non_empty |= non_empty;
                    if let Some(o1_aggs) = o1_aggs {
                        for (tmpl, o1_agg) in o1_templates.iter().zip(o1_aggs) {
                            let held =
                                groups.aggregates[tmpl.agg_index].merge(o1_agg, &[0], &watch)?;
                            groups.held = groups.held.saturating_add_signed(held);
                        }
                    }
                }
                drop(partials);
                let distinct_specs =
                    Arc::try_unwrap(distinct_specs).map_err(|_| atoms::internal())?;
                for spec in distinct_specs {
                    match spec.target {
                        SharedDistinct::Fixed(arc) => {
                            let mutexes = Arc::try_unwrap(arc).map_err(|_| atoms::internal())?;
                            let shards = mutexes
                                .map(|m| m.into_inner().unwrap_or_else(PoisonError::into_inner));
                            groups.aggregates[spec.agg_index].state =
                                State::DistinctFixed(DistinctFixed::Single(ShardedFixed {
                                    shards: Box::new(shards),
                                }));
                        }
                        SharedDistinct::Bytes(arc) => {
                            let mutexes = Arc::try_unwrap(arc).map_err(|_| atoms::internal())?;
                            let shards = mutexes
                                .map(|m| m.into_inner().unwrap_or_else(PoisonError::into_inner));
                            groups.aggregates[spec.agg_index].state =
                                State::DistinctBytes(DistinctBytes::Single(ShardedBytes {
                                    shards: Box::new(shards),
                                }));
                        }
                    }
                }
                let distinct_held = shared_held.load(AtomicOrdering::Acquire);
                groups.held = groups.held.saturating_add_signed(distinct_held);
                if saw_non_empty {
                    groups.check()?;
                }
            }
            ParallelMode::Ordered if workers > 1 => {
                let needs = Arc::new(groups.needs());
                groups.inserts = Some(Inserts {
                    watch: watch.clone(),
                    budget: Arc::new(Budget::new(limits.1)),
                    tasks: VecDeque::new(),
                });
                let text = match &groups.index {
                    Index::Bytes(index) => Some(index.text),
                    _ => None,
                };
                let (specs, dtype) = (Arc::new(aggregates), plan.dtype().clone());
                let session = lease.session().clone();
                let watch_map = watch.clone();
                let mut batches = plan
                    .stream(&lease, false, Some(workers))?
                    .map(move |batch| {
                        let (needs, session) = (needs.clone(), session.clone());
                        let (specs, dtype) = (specs.clone(), dtype.clone());
                        let watch = watch_map.clone();
                        async move {
                            let batch = batch.map_err(read_error)?;
                            tokio::spawn(async move {
                                watch.check()?;
                                let mut ctx = session.create_execution_ctx();
                                let mut batch = needs.prepare(batch, &mut ctx)?;
                                if batch.numbers.is_some() {
                                    // Without keys, there is nothing to look up.
                                    let groups = Groups::new(&dtype, 0, (*specs).clone(), limits)
                                        .map_err(Refusal::code)?;
                                    let mergeable = needs.mergeable();
                                    batch.aggregate(groups.aggregates, &mergeable, &mut ctx)?;
                                }
                                if let Some(text) = text {
                                    batch.hash(text, &mut ctx)?;
                                }
                                Ok::<Prepared, Atom>(batch)
                            })
                            .await
                            .map_err(|_| atoms::internal())?
                        }
                    })
                    .buffered(workers);
                let mut ctx = lease.session().create_execution_ctx();
                // One worker finds a few groups fastest. From the first batch with many, all look
                // them up, while the batches wait in line for the groups of their keys.
                let mut lookups: Option<Lookups> = None;
                let mut waiting = VecDeque::new();
                let mut copies = VecDeque::new();
                loop {
                    let batch = batches.next().await.transpose()?;
                    let left = if batch.is_some() { WAITING } else { 0 };
                    if let Some(batch) = batch {
                        watch.begin(Fault::SlowBatch)?;
                        if lookups.is_none()
                            && batch.numbers.is_none()
                            && batch.hashed.is_some()
                            && batch.rows >= MANY_KEYS_ROWS
                            && let Index::Bytes(index) = &mut groups.index
                        {
                            lookups = Some(Lookups::start(index));
                        }
                        match (&lookups, &batch.hashed) {
                            (Some(lookups), Some(hashed)) => {
                                lookups.send(hashed)?;
                                waiting.push_back(batch);
                            }
                            _ => groups.apply(batch, &watch, &mut ctx)?,
                        }
                    }
                    while waiting.len() > left
                        && let (Some(lookups), Some(batch)) = (&mut lookups, waiting.pop_front())
                    {
                        watch.check()?;
                        let copy = groups.receive(lookups, batch, &watch, &mut ctx).await?;
                        copies.extend(copy);
                    }
                    groups
                        .settle(if left == 0 { 0 } else { workers.min(INSERTS) })
                        .await?;
                    // Each keeps its batch until it is done.
                    while copies.len() > left
                        && let Some(copy) = copies.pop_front()
                    {
                        let keys = copy.await.map_err(|_| atoms::internal())??;
                        groups.key_rows.push(keys);
                    }
                    if left == 0 {
                        break;
                    }
                }
                if let (Some(lookups), Index::Bytes(index)) = (lookups, &mut groups.index) {
                    lookups.finish(index).await?;
                }
            }
            _ => {
                let mut ctx = lease.session().create_execution_ctx();
                let mut stream = plan.stream(&lease, false, None)?;
                while let Some(batch) = stream.next().await {
                    watch.begin(Fault::SlowBatch)?;
                    groups.update(batch.map_err(read_error)?, &mut ctx)?;
                }
            }
        }
        if let Some((derived, asked)) = derived {
            groups = derived.finish(groups, asked)?;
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
    let mut ctx = session.create_execution_ctx();
    let mut start = 0;
    for end in key_chunks(array, keys) {
        groups.update(
            nesting::slice(array, start..end).map_err(read_error)?,
            &mut ctx,
        )?;
        start = end;
    }
    groups.update(
        nesting::slice(array, start..array.len()).map_err(read_error)?,
        &mut ctx,
    )?;
    Ok(Partial::new(groups))
}

/// Where the chunks of a key end, except for the last. A chunk may hold a dictionary, whose codes
/// are faster to group by than its values, and all chunks together would be decoded.
fn key_chunks(array: &ArrayRef, keys: usize) -> Vec<usize> {
    let Some(table) = array.as_opt::<Struct>() else {
        return Vec::new();
    };
    let mut keys = table.iter_unmasked_fields().take(keys);
    let Some(chunked) = keys.find_map(|key| key.as_opt::<Chunked>()) else {
        return Vec::new();
    };
    let chunks = ChunkedArraySlotsExt::chunks(chunked);
    if array.len() / chunks.len().max(1) < MANY_KEYS_ROWS {
        return Vec::new();
    }
    let mut end = 0;
    let mut ends: Vec<usize> = chunks
        .iter()
        .map(|chunk| {
            end += chunk.len();
            end
        })
        .collect();
    ends.pop();
    ends
}

/// Builds the table of groups.
#[rustler::nif(schedule = "DirtyCpu")]
fn groups_finish(
    env: Env<'_>,
    part: ResourceArc<Partial>,
    names: Vec<String>,
    left: Option<u64>,
) -> Term<'_> {
    guarded(env, || finish(&part, names, &Watch::new(left)))
}

fn finish(part: &Partial, names: Vec<String>, watch: &Watch) -> Result<EncodedArray, Atom> {
    watch.begin(Fault::SlowFinish)?;
    let session = &request::executor()?.session;
    let array = part
        .0
        .take()?
        .finish(names, watch, &mut session.create_execution_ctx())?;
    Ok(EncodedArray::new(array))
}

/// Adds the groups of a later part of the data to `into`. The later part is used up.
#[rustler::nif(schedule = "DirtyCpu")]
fn groups_merge(
    into: ResourceArc<Partial>,
    part: ResourceArc<Partial>,
    left: Option<u64>,
) -> Result<Atom, Atom> {
    caught(|| {
        let watch = Watch::new(left);
        watch.begin(Fault::SlowMerge)?;
        let mut ctx = request::executor()?.session.create_execution_ctx();
        let later = part.0.take()?;
        into.0.update(
            |groups| groups.held,
            |groups| groups.merge(later, &watch, &mut ctx),
        )?;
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
    let numbers = groups.assign(&fields(keys.clone(), &mut ctx)?, keys.len(), None, &mut ctx)?;
    let parts = match numbers {
        // All rows are in one group, if there are any.
        _ if groups.len == 1 => vec![compact(rows.clone(), &mut ctx).map_err(read_error)?],
        None => Vec::new(),
        Some(numbers) => {
            let members: Vec<ArrayRef> = if u32::try_from(rows.len()).is_ok() {
                let mut members: Vec<Vec<u32>> = vec![Vec::new(); groups.len];
                for (row, group) in numbers.into_iter().enumerate() {
                    members[group as usize].push(row as u32);
                }
                members.into_iter().map(row_indices_u32).collect()
            } else {
                let mut members: Vec<Vec<u64>> = vec![Vec::new(); groups.len];
                for (row, group) in numbers.into_iter().enumerate() {
                    members[group as usize].push(row as u64);
                }
                members.into_iter().map(row_indices).collect()
            };
            split_rows(rows, &members, &mut ctx)?
        }
    };
    let parts = parts
        .into_iter()
        .map(|part| ResourceArc::new(Array::new(part)))
        .collect();
    let keys = groups.finish(names, &Watch::new(None), &mut ctx)?;
    Ok((ResourceArc::new(Array::new(keys)), parts))
}

/// Rows from which several threads split a column.
const SPLIT_ROWS: usize = 65_536;
/// Groups from which a column is decoded before it is split, and split by several threads. With
/// fewer, copying the rows takes most of the time, which neither makes faster.
const SPLIT_GROUPS: usize = 4;

/// Copies the rows of each group. A column is decoded once for all groups, unless there are few,
/// and only one at a time takes memory beside the result.
fn split_rows(
    rows: &ArrayRef,
    members: &[ArrayRef],
    ctx: &mut ExecutionCtx,
) -> Result<Vec<ArrayRef>, Atom> {
    let DType::Struct(names, Nullability::NonNullable) = rows.dtype().clone() else {
        return split_column(rows, members, ctx);
    };
    let mut parts: Vec<Vec<ArrayRef>> = vec![Vec::new(); members.len()];
    for column in fields(rows.clone(), ctx)? {
        for (part, column) in parts.iter_mut().zip(split_column(&column, members, ctx)?) {
            part.push(column);
        }
    }
    let parts = parts.into_iter().zip(members).map(|(columns, members)| {
        let validity = Validity::NonNullable;
        StructArray::try_new_with_dtype(columns, names.clone(), members.len(), validity)
            .map(IntoArray::into_array)
            .map_err(read_error)
    });
    parts.collect()
}

fn split_column(
    column: &ArrayRef,
    members: &[ArrayRef],
    ctx: &mut ExecutionCtx,
) -> Result<Vec<ArrayRef>, Atom> {
    let few = members.len() < SPLIT_GROUPS;
    let column = if few {
        column.clone()
    } else if matches!(
        column.dtype(),
        DType::Struct(..) | DType::List(..) | DType::FixedSizeList(..)
    ) {
        // The columns inside of it are decoded too.
        compact(column.clone(), ctx).map_err(read_error)?
    } else {
        decoded(column, ctx)?
    };
    let threads = if few || column.len() < SPLIT_ROWS {
        1
    } else {
        parallel::threads(column.len())
    };
    let session = ctx.session().clone();
    parallel::each(threads, members.iter().collect(), |members: &ArrayRef| {
        let part = column.take(members.clone());
        let mut ctx = session.create_execution_ctx();
        part.and_then(|part| compact(part, &mut ctx))
            .map_err(read_error)
    })
}
