//! Converts arrays to BEAM terms directly into ERTS list cells and maps without intermediate
//! `Vec<Term>` copies or whole-column `ChunkedArray` canonicalization.

use std::ffi::{c_int, c_uint};

use rustler::sys::{
    ERL_NIF_TERM, ErlNifEnv, enif_make_double, enif_make_int, enif_make_int64, enif_make_list_cell,
    enif_make_list_from_array, enif_make_map_from_arrays, enif_make_sub_binary, enif_make_uint,
    enif_make_uint64,
};
use rustler::{Atom, Env, NewBinary, Term};
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::chunked::ChunkedArraySlotsExt;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex::array::arrays::listview::{ListViewArraySlotsExt, ListViewRebuildMode};
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::varbinview::BinaryView;
use vortex::array::arrays::{
    Chunked, Constant, DecimalArray, Dict, PrimitiveArray, VarBinViewArray,
};
use vortex::array::buffer::BufferHandle;
use vortex::array::{
    ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_decimal_value_type,
    match_each_integer_ptype, match_each_native_ptype,
};
use vortex::buffer::ByteBuffer;
use vortex::dtype::half::f16;
use vortex::dtype::{DType, NativeDecimalType, NativePType, PType};
use vortex::mask::Mask;
use vortex::scalar::DecimalValue;
use vortex::temporal::datetime::AnyTemporal;

use crate::convert::{self, MAX_DEPTH, Style};
use crate::group::{Cells, Column};
use crate::local::read_error;
use crate::structs::{Decimals, Templates, Temporal};
use crate::{atoms, engine};

/// What `convert::scalar_output` charges for one value.
const TERM_BYTES: usize = 32;

/// Bytes written into one binary before the strings are cut from it.
///
/// Allocating each string costs several times more than cutting it from a block. The BEAM copies
/// strings of up to 64 bytes out of the block, but longer ones keep it alive, so it stays small:
/// a caller that keeps one string retains at most this much.
const STRING_BLOCK_BYTES: usize = 1024;

/// Fixed stack staging window for streaming strings in reverse into BEAM list cells.
const STRING_WINDOW: usize = 128;

#[derive(Clone, Copy)]
struct RawAtoms<'s> {
    style: &'s Style,
    structs: Option<&'s Templates>,
    nil: ERL_NIF_TERM,
    true_: ERL_NIF_TERM,
    false_: ERL_NIF_TERM,
    nan: ERL_NIF_TERM,
    inf: ERL_NIF_TERM,
    neg_inf: ERL_NIF_TERM,
}

impl<'s> RawAtoms<'s> {
    #[inline]
    fn get(style: &'s Style, structs: Option<&'s Templates>) -> Self {
        Self {
            style,
            structs,
            nil: atoms::nil().as_c_arg(),
            true_: rustler::types::atom::true_().as_c_arg(),
            false_: rustler::types::atom::false_().as_c_arg(),
            nan: atoms::nan().as_c_arg(),
            inf: atoms::infinity().as_c_arg(),
            neg_inf: atoms::neg_infinity().as_c_arg(),
        }
    }
}

#[inline(always)]
fn encode_raw_float(env: *mut ErlNifEnv, value: f64, raw: &RawAtoms) -> ERL_NIF_TERM {
    if value.is_finite() {
        unsafe { enif_make_double(env, value) }
    } else if value.is_nan() {
        raw.nan
    } else if value.is_sign_positive() {
        raw.inf
    } else {
        raw.neg_inf
    }
}

trait RawNumber: NativePType {
    fn to_raw_term(self, env: *mut ErlNifEnv, raw: &RawAtoms) -> ERL_NIF_TERM;
}

impl RawNumber for u8 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, _raw: &RawAtoms) -> ERL_NIF_TERM {
        unsafe { enif_make_uint(env, c_uint::from(self)) }
    }
}

impl RawNumber for u16 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, _raw: &RawAtoms) -> ERL_NIF_TERM {
        unsafe { enif_make_uint(env, c_uint::from(self)) }
    }
}

impl RawNumber for u32 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, _raw: &RawAtoms) -> ERL_NIF_TERM {
        unsafe { enif_make_uint(env, self as c_uint) }
    }
}

impl RawNumber for u64 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, _raw: &RawAtoms) -> ERL_NIF_TERM {
        unsafe { enif_make_uint64(env, self) }
    }
}

impl RawNumber for i8 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, _raw: &RawAtoms) -> ERL_NIF_TERM {
        unsafe { enif_make_int(env, c_int::from(self)) }
    }
}

impl RawNumber for i16 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, _raw: &RawAtoms) -> ERL_NIF_TERM {
        unsafe { enif_make_int(env, c_int::from(self)) }
    }
}

impl RawNumber for i32 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, _raw: &RawAtoms) -> ERL_NIF_TERM {
        unsafe { enif_make_int(env, self as c_int) }
    }
}

impl RawNumber for i64 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, _raw: &RawAtoms) -> ERL_NIF_TERM {
        unsafe { enif_make_int64(env, self) }
    }
}

impl RawNumber for f64 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, raw: &RawAtoms) -> ERL_NIF_TERM {
        encode_raw_float(env, self, raw)
    }
}

impl RawNumber for f32 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, raw: &RawAtoms) -> ERL_NIF_TERM {
        encode_raw_float(env, f64::from(self), raw)
    }
}

impl RawNumber for f16 {
    #[inline(always)]
    fn to_raw_term(self, env: *mut ErlNifEnv, raw: &RawAtoms) -> ERL_NIF_TERM {
        encode_raw_float(env, self.to_f64(), raw)
    }
}

#[inline(always)]
fn charge(budget: &mut usize, bytes: usize) -> Result<(), Atom> {
    *budget = budget
        .checked_sub(bytes)
        .ok_or_else(atoms::resource_limit)?;
    Ok(())
}

/// Terms per row before nulls and variable-length lists. Checked before a compressed array is
/// decoded, because a constant array of wide lists is small only while it is compressed.
fn terms_per_row(dtype: &DType) -> usize {
    1usize.saturating_add(match dtype {
        DType::Struct(..) => engine::schema_fields(dtype)
            .into_iter()
            .flatten()
            .map(|(_, child)| terms_per_row(&child))
            .fold(0, usize::saturating_add),
        DType::FixedSizeList(child, size, _) => terms_per_row(child).saturating_mul(*size as usize),
        DType::Extension(ext) if convert::is_uuid(ext) => 0,
        DType::Extension(ext) => terms_per_row(ext.storage_dtype()),
        _ => 0,
    })
}

#[inline]
fn is_fast_dtype(dtype: &DType) -> bool {
    match dtype {
        DType::Bool(_)
        | DType::Primitive(..)
        | DType::Decimal(..)
        | DType::Utf8(_)
        | DType::Binary(_)
        | DType::List(..)
        | DType::FixedSizeList(..)
        | DType::Struct(..) => true,
        DType::Extension(ext) => {
            ext.metadata_opt::<AnyTemporal>().is_some() || convert::is_uuid(ext)
        }
        _ => false,
    }
}

/// Direct-mapped cache of 24 KiB from a `BinaryView`'s 128-bit identity to its already-allocated
/// BEAM binary term within one `VarBinViewArray` chunk.
/// `term == 0` marks an empty slot (a valid `ERL_NIF_TERM` is never 0).
struct RecentStrings {
    /// The two halves of a view, as the alignment of an `u128` would add 8 bytes, and the term.
    slots: Vec<(u64, u64, ERL_NIF_TERM)>,
}

impl RecentStrings {
    const BITS: u32 = 10;
    const LEN: usize = 1 << Self::BITS;

    fn new() -> Self {
        Self {
            slots: vec![(0, 0, 0); Self::LEN],
        }
    }

    #[inline(always)]
    fn slot_index(key: u128) -> usize {
        let hash = ((key ^ (key >> 64)) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (hash >> (u64::BITS - Self::BITS)) as usize
    }

    #[inline(always)]
    fn get(&self, key: u128) -> Option<ERL_NIF_TERM> {
        let (low, high, term) = self.slots[Self::slot_index(key)];
        (term != 0 && low == key as u64 && high == (key >> 64) as u64).then_some(term)
    }

    #[inline(always)]
    fn insert(&mut self, key: u128, term: ERL_NIF_TERM) {
        self.slots[Self::slot_index(key)] = (key as u64, (key >> 64) as u64, term);
    }
}

#[inline(always)]
fn view_bytes<'a>(view: &'a BinaryView, buffers: &'a [ByteBuffer]) -> &'a [u8] {
    if view.is_inlined() {
        view.as_inlined().value()
    } else {
        let view = view.as_view();
        &buffers[view.buffer_index as usize].as_slice()[view.as_range()]
    }
}

fn flush_string_batch(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    pending: &mut Vec<(usize, u128, &[u8])>,
    total_bytes: &mut usize,
    out_terms: &mut [ERL_NIF_TERM],
    recent: &mut RecentStrings,
) {
    if pending.is_empty() {
        return;
    }
    let mut block = NewBinary::new(env, *total_bytes);
    let mut unwritten = block.as_mut_slice();
    for &(_, _, slice) in pending.iter() {
        let (target, after) = unwritten.split_at_mut(slice.len());
        target.copy_from_slice(slice);
        unwritten = after;
    }
    let block_term: Term<'_> = block.into();
    let block_raw = block_term.as_c_arg();
    if pending.len() == 1 || *total_bytes == 0 {
        for &(slot, key, _) in pending.iter() {
            out_terms[slot] = block_raw;
            recent.insert(key, block_raw);
        }
    } else {
        let mut start = 0usize;
        for &(slot, key, slice) in pending.iter() {
            let sub = unsafe { enif_make_sub_binary(raw_env, block_raw, start, slice.len()) };
            out_terms[slot] = sub;
            recent.insert(key, sub);
            start += slice.len();
        }
    }
    pending.clear();
    *total_bytes = 0;
}

/// Streams a `VarBinViewArray` in reverse directly into BEAM list cells using a fixed ~24 KiB
/// deduplication cache and `STRING_BLOCK_BYTES` sub-binary packing.
fn strings_to_list(
    env: Env<'_>,
    array: &VarBinViewArray,
    valid: &Mask,
    raw: &RawAtoms,
    budget: &mut usize,
    tail: &mut ERL_NIF_TERM,
) -> Result<(), Atom> {
    let views = array.views();
    if views.is_empty() {
        return Ok(());
    }
    let raw_env = env.as_c_arg();
    let buffers: Vec<ByteBuffer> = array
        .data_buffers()
        .iter()
        .map(BufferHandle::to_host_sync)
        .collect();
    let mut recent = RecentStrings::new();
    let mut pending: Vec<(usize, u128, &[u8])> = Vec::with_capacity(STRING_WINDOW);
    let mut pending_bytes = 0usize;
    let mut window = [raw.nil; STRING_WINDOW];

    let mut end = views.len();
    while end > 0 {
        let start = end.saturating_sub(STRING_WINDOW);
        let wlen = end - start;
        match valid {
            Mask::AllTrue(_) => {
                for (i, view) in views[start..end].iter().enumerate() {
                    encode_string_slot(
                        env,
                        raw_env,
                        i,
                        view,
                        &buffers,
                        budget,
                        &mut recent,
                        &mut pending,
                        &mut pending_bytes,
                        &mut window[..wlen],
                    )?;
                }
            }
            Mask::AllFalse(_) => {
                window[..wlen].fill(raw.nil);
            }
            Mask::Values(values) => {
                let bits = values.bit_buffer();
                for (i, view) in views[start..end].iter().enumerate() {
                    if !bits.value(start + i) {
                        window[i] = raw.nil;
                        continue;
                    }
                    encode_string_slot(
                        env,
                        raw_env,
                        i,
                        view,
                        &buffers,
                        budget,
                        &mut recent,
                        &mut pending,
                        &mut pending_bytes,
                        &mut window[..wlen],
                    )?;
                }
            }
        }
        flush_string_batch(
            env,
            raw_env,
            &mut pending,
            &mut pending_bytes,
            &mut window[..wlen],
            &mut recent,
        );
        for &term in window[..wlen].iter().rev() {
            *tail = unsafe { enif_make_list_cell(raw_env, term, *tail) };
        }
        end = start;
    }
    Ok(())
}

/// Appends encoded string `ERL_NIF_TERM`s for `array` into `out`.
fn strings_into_vec(
    env: Env<'_>,
    array: &VarBinViewArray,
    valid: &Mask,
    raw: &RawAtoms,
    budget: &mut usize,
    out: &mut Vec<ERL_NIF_TERM>,
) -> Result<(), Atom> {
    let views = array.views();
    let len = views.len();
    if len == 0 {
        return Ok(());
    }
    let raw_env = env.as_c_arg();
    let base = out.len();
    out.resize(base + len, raw.nil);
    if matches!(valid, Mask::AllFalse(_)) {
        return Ok(());
    }
    let buffers: Vec<ByteBuffer> = array
        .data_buffers()
        .iter()
        .map(BufferHandle::to_host_sync)
        .collect();
    let mut recent = RecentStrings::new();
    let mut pending: Vec<(usize, u128, &[u8])> = Vec::with_capacity(STRING_WINDOW);
    let mut pending_bytes = 0usize;
    let dst = &mut out[base..base + len];

    match valid {
        Mask::AllTrue(_) => {
            for (i, view) in views.iter().enumerate() {
                encode_string_slot(
                    env,
                    raw_env,
                    i,
                    view,
                    &buffers,
                    budget,
                    &mut recent,
                    &mut pending,
                    &mut pending_bytes,
                    dst,
                )?;
            }
        }
        Mask::AllFalse(_) => {}
        Mask::Values(values) => {
            let bits = values.bit_buffer();
            for (i, view) in views.iter().enumerate() {
                if !bits.value(i) {
                    continue;
                }
                encode_string_slot(
                    env,
                    raw_env,
                    i,
                    view,
                    &buffers,
                    budget,
                    &mut recent,
                    &mut pending,
                    &mut pending_bytes,
                    dst,
                )?;
            }
        }
    }
    flush_string_batch(
        env,
        raw_env,
        &mut pending,
        &mut pending_bytes,
        dst,
        &mut recent,
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn encode_string_slot<'a>(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    slot: usize,
    view: &'a BinaryView,
    buffers: &'a [ByteBuffer],
    budget: &mut usize,
    recent: &mut RecentStrings,
    pending: &mut Vec<(usize, u128, &'a [u8])>,
    pending_bytes: &mut usize,
    out_terms: &mut [ERL_NIF_TERM],
) -> Result<(), Atom> {
    charge(budget, view.len() as usize)?;
    let key = view.as_u128();
    if let Some(cached) = recent.get(key) {
        out_terms[slot] = cached;
        return Ok(());
    }
    let slice = view_bytes(view, buffers);
    if !pending.is_empty()
        && (*pending_bytes + slice.len() > STRING_BLOCK_BYTES || pending.len() >= STRING_WINDOW)
    {
        flush_string_batch(env, raw_env, pending, pending_bytes, out_terms, recent);
        if let Some(cached) = recent.get(key) {
            out_terms[slot] = cached;
            return Ok(());
        }
    }
    if slice.len() >= STRING_BLOCK_BYTES {
        let term = convert::binary(env, slice).as_c_arg();
        out_terms[slot] = term;
        recent.insert(key, term);
    } else {
        pending.push((slot, key, slice));
        *pending_bytes += slice.len();
    }
    Ok(())
}

/// Adds a term for each value in front of `tail`, from the last value to the first.
fn prepend_each<T: Copy>(
    raw_env: *mut ErlNifEnv,
    values: &[T],
    valid: &Mask,
    nil: ERL_NIF_TERM,
    tail: &mut ERL_NIF_TERM,
    mut term: impl FnMut(T) -> Result<ERL_NIF_TERM, Atom>,
) -> Result<(), Atom> {
    let bits = match valid {
        Mask::Values(values) => Some(values.bit_buffer()),
        Mask::AllTrue(_) | Mask::AllFalse(_) => None,
    };
    for (row, &value) in values.iter().enumerate().rev() {
        let term = if bits.map_or(valid.all_true(), |bits| bits.value(row)) {
            term(value)?
        } else {
            nil
        };
        *tail = unsafe { enif_make_list_cell(raw_env, term, *tail) };
    }
    Ok(())
}

/// Adds a term for each value to `out`.
fn append_each<T: Copy>(
    values: &[T],
    valid: &Mask,
    nil: ERL_NIF_TERM,
    out: &mut Vec<ERL_NIF_TERM>,
    mut term: impl FnMut(T) -> Result<ERL_NIF_TERM, Atom>,
) -> Result<(), Atom> {
    let bits = match valid {
        Mask::Values(values) => Some(values.bit_buffer()),
        Mask::AllTrue(_) | Mask::AllFalse(_) => None,
    };
    for (row, &value) in values.iter().enumerate() {
        out.push(if bits.map_or(valid.all_true(), |bits| bits.value(row)) {
            term(value)?
        } else {
            nil
        });
    }
    Ok(())
}

/// Writes the unscaled integers of a decimal column, or its Decimals.
struct Unscaled<'a, D> {
    env: Env<'a>,
    structs: Option<Decimals<'a>>,
    /// The smallest and largest value that the precision allows, if `D` holds others.
    range: Option<(D, D)>,
}

impl<'a, D: NativeDecimalType> Unscaled<'a, D>
where
    DecimalValue: From<D>,
{
    fn new(env: Env<'a>, array: &DecimalArray, raw: &RawAtoms) -> Result<Self, Atom> {
        let precision = usize::from(array.decimal_dtype().precision());
        let least = D::MIN_BY_PRECISION.get(precision).copied();
        let scale = array.decimal_dtype().scale();
        let structs = raw
            .structs
            .map(|templates| Decimals::new(env, templates, scale));
        Ok(Self {
            env,
            structs: structs.transpose()?,
            range: least.zip(D::MAX_BY_PRECISION.get(precision).copied()),
        })
    }

    #[inline]
    fn term(&self, value: D) -> Result<ERL_NIF_TERM, Atom> {
        // Files are read without checking this.
        if self
            .range
            .is_some_and(|(least, most)| value < least || value > most)
        {
            return Err(atoms::invalid_format());
        }
        let raw_env = self.env.as_c_arg();
        let small = <i64 as vortex::dtype::BigCast>::from(value);
        let wide = |magnitude| {
            convert::unscaled_output(self.env, &value.into(), magnitude).map(|term| term.as_c_arg())
        };
        let Some(structs) = &self.structs else {
            return match small {
                Some(value) => Ok(unsafe { enif_make_int64(raw_env, value) }),
                None => wide(false),
            };
        };
        let magnitude = match small {
            Some(value) => unsafe { enif_make_uint64(raw_env, value.unsigned_abs()) },
            None => wide(true)?,
        };
        structs.term(value < D::default(), magnitude)
    }
}

/// The integers of a temporal column, of 32 or 64 bits. Charges for them, which are values below the extension.
fn stored_integers(
    storage: &ArrayRef,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
) -> Result<PrimitiveArray, Atom> {
    if depth >= MAX_DEPTH {
        return Err(atoms::resource_limit());
    }
    charge(budget, storage.len() * TERM_BYTES)?;
    storage
        .clone()
        .execute::<PrimitiveArray>(ctx)
        .map_err(read_error)
}

/// Encodes every element of `array` straight into a BEAM list without allocating intermediate
/// `Vec<Term>` buffers or concatenating `ChunkedArray` chunks.
///
/// With `structs`, dates, times and decimals become copies of them. This fails with `inexact` for
/// a value that has no exact struct, even if it is below a null that hides it.
pub fn list_term<'a>(
    env: Env<'a>,
    array: &ArrayRef,
    ctx: &mut ExecutionCtx,
    budget: &mut usize,
    style: &Style,
    structs: Option<&Templates>,
) -> Result<Term<'a>, Atom> {
    let len = array.len();
    if len == 0 {
        return Ok(Term::list_new_empty(env));
    }
    let minimum = terms_per_row(array.dtype())
        .saturating_mul(len)
        .saturating_mul(TERM_BYTES);
    if minimum > *budget {
        return Err(atoms::resource_limit());
    }
    let raw = RawAtoms::get(style, structs);
    if let Some(list) = repeated_list(env, array, &raw, budget, ctx)? {
        return Ok(list);
    }
    let mut tail = Term::list_new_empty(env).as_c_arg();
    prepend_array_to_list(env, array, &raw, budget, 0, ctx, &mut tail)?;
    Ok(unsafe { Term::new(env, tail) })
}

/// Values of a dictionary, for each of its rows, from which terms are made only once.
const ROWS_PER_VALUE: usize = 4;

/// Encodes a column of dictionaries and constants with one term for each stored value, which all
/// of its rows share. Returns `None`, and charges nothing, for any other column.
fn repeated_list<'a>(
    env: Env<'a>,
    array: &ArrayRef,
    raw: &RawAtoms,
    budget: &mut usize,
    ctx: &mut ExecutionCtx,
) -> Result<Option<Term<'a>>, Atom> {
    let chunks: Vec<&ArrayRef> = match array.as_opt::<Chunked>() {
        Some(chunked) => ChunkedArraySlotsExt::chunks(chunked).iter().collect(),
        None => vec![array],
    };
    let text = matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_));
    let repeated = |chunk: &&ArrayRef| {
        chunk.is::<Constant>()
            || chunk
                .as_opt::<Dict>()
                .is_some_and(|dict| dict.values().len() <= chunk.len() / ROWS_PER_VALUE)
    };
    if !text || !chunks.iter().all(repeated) || u32::try_from(array.len()).is_err() {
        return Ok(None);
    }
    let mut left = *budget;
    let mut terms: Vec<ERL_NIF_TERM> = Vec::with_capacity(array.len());
    // Chunks often share their values.
    let mut known: Option<(ArrayRef, Vec<ERL_NIF_TERM>, Vec<usize>)> = None;
    for chunk in chunks {
        charge(&mut left, chunk.len() * TERM_BYTES)?;
        let (stored, codes) = match chunk.as_opt::<Dict>() {
            Some(dict) => (dict.values().clone(), Some(dict.codes().clone())),
            None => (
                chunk.slice(0..chunk.len().min(1)).map_err(read_error)?,
                None,
            ),
        };
        if !matches!(&known, Some((last, ..)) if ArrayRef::ptr_eq(last, &stored)) {
            let column = Column::read(stored.clone(), ctx)?;
            let Cells::Bytes(strings) = &column.cells else {
                return Err(atoms::internal());
            };
            // A slice keeps the values that none of its rows have.
            let size: usize = (0..stored.len()).map(|row| strings.get(row).len()).sum();
            if size > left {
                return Ok(None);
            }
            let (mut values, mut sizes) = (Vec::new(), Vec::new());
            for row in 0..stored.len() {
                let bytes = if column.valid.value(row) {
                    Some(strings.get(row))
                } else {
                    None
                };
                values.push(bytes.map_or(raw.nil, |bytes| convert::binary(env, bytes).as_c_arg()));
                sizes.push(bytes.map_or(0, <[u8]>::len));
            }
            known = Some((stored, values, sizes));
        }
        let Some((_, values, sizes)) = &known else {
            return Err(atoms::internal());
        };
        let Some(codes) = codes else {
            if let (Some(&value), Some(&size)) = (values.first(), sizes.first()) {
                charge(&mut left, chunk.len().saturating_mul(size))?;
                terms.resize(terms.len() + chunk.len(), value);
            }
            continue;
        };
        let codes = Column::read(codes, ctx)?;
        let Cells::Primitive(numbers) = &codes.cells else {
            return Err(atoms::internal());
        };
        let mut bytes = 0usize;
        let before = terms.len();
        match_each_integer_ptype!(numbers.ptype(), |T| {
            let numbers = numbers.as_slice::<T>();
            let all = codes.valid.all_true();
            for (row, &code) in numbers.iter().enumerate() {
                if all || codes.valid.value(row) {
                    // A damaged file may hold any code.
                    let code = code as usize;
                    let (Some(&value), Some(&size)) = (values.get(code), sizes.get(code)) else {
                        return Err(atoms::invalid_format());
                    };
                    terms.push(value);
                    bytes = bytes.saturating_add(size);
                } else {
                    terms.push(raw.nil);
                }
            }
        });
        if terms.len() - before != chunk.len() {
            return Err(atoms::invalid_format());
        }
        charge(&mut left, bytes)?;
    }
    *budget = left;
    // SAFETY: All terms were made in `env`, and there are as many as the length says.
    Ok(Some(unsafe {
        let list = enif_make_list_from_array(env.as_c_arg(), terms.as_ptr(), terms.len() as u32);
        Term::new(env, list)
    }))
}

fn prepend_array_to_list(
    env: Env<'_>,
    array: &ArrayRef,
    raw: &RawAtoms,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
    tail: &mut ERL_NIF_TERM,
) -> Result<(), Atom> {
    let len = array.len();
    if len == 0 {
        return Ok(());
    }
    if depth >= MAX_DEPTH {
        return Err(atoms::resource_limit());
    }
    if let Some(chunked) = array.as_opt::<Chunked>() {
        let chunks = ChunkedArraySlotsExt::chunks(chunked);
        for index in (0..chunks.len()).rev() {
            let Some(chunk) = chunks.get(index) else {
                continue;
            };
            prepend_array_to_list(env, chunk, raw, budget, depth, ctx, tail)?;
        }
        return Ok(());
    }
    if !is_fast_dtype(array.dtype()) {
        return prepend_probe_to_list(env, array, raw.style, budget, depth, ctx, tail);
    }

    charge(budget, len * TERM_BYTES)?;
    let raw_env = env.as_c_arg();
    let valid = array
        .validity()
        .and_then(|validity| validity.execute_mask(len, ctx))
        .map_err(read_error)?;
    if matches!(valid, Mask::AllFalse(_)) {
        for _ in 0..len {
            *tail = unsafe { enif_make_list_cell(raw_env, raw.nil, *tail) };
        }
        return Ok(());
    }

    match array
        .clone()
        .execute::<Canonical>(ctx)
        .map_err(read_error)?
    {
        Canonical::Bool(array) => {
            let bits = array.to_bit_buffer();
            match &valid {
                Mask::AllTrue(_) => {
                    for i in (0..len).rev() {
                        let t = if bits.value(i) { raw.true_ } else { raw.false_ };
                        *tail = unsafe { enif_make_list_cell(raw_env, t, *tail) };
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for i in (0..len).rev() {
                        let t = if vbits.value(i) {
                            if bits.value(i) { raw.true_ } else { raw.false_ }
                        } else {
                            raw.nil
                        };
                        *tail = unsafe { enif_make_list_cell(raw_env, t, *tail) };
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        Canonical::Primitive(array) => match_each_native_ptype!(array.ptype(), |T| {
            let slice = array.as_slice::<T>();
            match &valid {
                Mask::AllTrue(_) => {
                    for &val in slice.iter().rev() {
                        let t = val.to_raw_term(raw_env, raw);
                        *tail = unsafe { enif_make_list_cell(raw_env, t, *tail) };
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for (i, &val) in slice.iter().enumerate().rev() {
                        let t = if vbits.value(i) {
                            val.to_raw_term(raw_env, raw)
                        } else {
                            raw.nil
                        };
                        *tail = unsafe { enif_make_list_cell(raw_env, t, *tail) };
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }),
        Canonical::Decimal(array) => match_each_decimal_value_type!(array.values_type(), |D| {
            let unscaled = Unscaled::<D>::new(env, &array, raw)?;
            let values = array.buffer::<D>();
            prepend_each(raw_env, &values, &valid, raw.nil, tail, |v| {
                unscaled.term(v)
            })
        }),
        Canonical::VarBinView(array) => strings_to_list(env, &array, &valid, raw, budget, tail),
        Canonical::Extension(array) if convert::is_uuid(array.ext_dtype()) => {
            let storage = array
                .storage_array()
                .clone()
                .execute::<Canonical>(ctx)
                .map_err(read_error)?;
            let Canonical::FixedSizeList(storage) = storage else {
                return Err(atoms::internal());
            };
            let bytes = storage
                .elements()
                .clone()
                .execute::<PrimitiveArray>(ctx)
                .map_err(read_error)?;
            let chunks = bytes
                .as_slice::<u8>()
                .chunks_exact(storage.list_size() as usize);
            match &valid {
                Mask::AllTrue(_) => {
                    for uuid in chunks.rev() {
                        let t = raw.style.uuid(env, uuid).as_c_arg();
                        *tail = unsafe { enif_make_list_cell(raw_env, t, *tail) };
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for (i, uuid) in chunks.enumerate().rev() {
                        let t = if vbits.value(i) {
                            raw.style.uuid(env, uuid).as_c_arg()
                        } else {
                            raw.nil
                        };
                        *tail = unsafe { enif_make_list_cell(raw_env, t, *tail) };
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        Canonical::Extension(array) => {
            let temporal = match raw.structs {
                Some(templates) => Temporal::new(env, templates, array.ext_dtype(), len)?,
                None => None,
            };
            let storage = array.storage_array();
            let Some(mut temporal) = temporal else {
                return prepend_array_to_list(env, storage, raw, budget, depth + 1, ctx, tail);
            };
            let counts = stored_integers(storage, budget, depth + 1, ctx)?;
            if counts.ptype() == PType::I32 {
                prepend_each(
                    raw_env,
                    counts.as_slice::<i32>(),
                    &valid,
                    raw.nil,
                    tail,
                    |v| temporal.term(v.into()),
                )
            } else {
                prepend_each(
                    raw_env,
                    counts.as_slice::<i64>(),
                    &valid,
                    raw.nil,
                    tail,
                    |v| temporal.term(v),
                )
            }
        }
        Canonical::Struct(array) => {
            let ncols = array.names().len();
            let mut keys = Vec::with_capacity(ncols);
            let mut columns = Vec::with_capacity(ncols);
            for (name, field) in array.names().iter().zip(array.iter_unmasked_fields()) {
                keys.push(raw.style.key(env, name.as_ref()).as_c_arg());
                columns.push(raw_terms(env, field, raw, budget, depth + 1, ctx)?);
            }
            let mut row_vals = vec![raw.nil; ncols];
            match &valid {
                Mask::AllTrue(_) => {
                    for index in (0..len).rev() {
                        for (cell, col) in row_vals.iter_mut().zip(&columns) {
                            *cell = col[index];
                        }
                        let mut map: ERL_NIF_TERM = 0;
                        if unsafe {
                            enif_make_map_from_arrays(
                                raw_env,
                                keys.as_ptr(),
                                row_vals.as_ptr(),
                                ncols,
                                &mut map,
                            )
                        } == 0
                        {
                            return Err(atoms::internal());
                        }
                        *tail = unsafe { enif_make_list_cell(raw_env, map, *tail) };
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for index in (0..len).rev() {
                        let cell_term = if vbits.value(index) {
                            for (cell, col) in row_vals.iter_mut().zip(&columns) {
                                *cell = col[index];
                            }
                            let mut map: ERL_NIF_TERM = 0;
                            if unsafe {
                                enif_make_map_from_arrays(
                                    raw_env,
                                    keys.as_ptr(),
                                    row_vals.as_ptr(),
                                    ncols,
                                    &mut map,
                                )
                            } == 0
                            {
                                return Err(atoms::internal());
                            }
                            map
                        } else {
                            raw.nil
                        };
                        *tail = unsafe { enif_make_list_cell(raw_env, cell_term, *tail) };
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        Canonical::FixedSizeList(array) => {
            let size = array.list_size() as usize;
            let elements = raw_terms(env, array.elements(), raw, budget, depth + 1, ctx)?;
            match &valid {
                Mask::AllTrue(_) => {
                    for index in (0..len).rev() {
                        let slice = &elements[index * size..(index + 1) * size];
                        let list = unsafe {
                            enif_make_list_from_array(raw_env, slice.as_ptr(), slice.len() as u32)
                        };
                        *tail = unsafe { enif_make_list_cell(raw_env, list, *tail) };
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for index in (0..len).rev() {
                        let t = if vbits.value(index) {
                            let slice = &elements[index * size..(index + 1) * size];
                            unsafe {
                                enif_make_list_from_array(
                                    raw_env,
                                    slice.as_ptr(),
                                    slice.len() as u32,
                                )
                            }
                        } else {
                            raw.nil
                        };
                        *tail = unsafe { enif_make_list_cell(raw_env, t, *tail) };
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        Canonical::List(array) => {
            // Lists may share elements, so bound their total before copying them apart.
            let raw_sizes = lengths(array.sizes(), ctx)?;
            let total: usize = match &valid {
                Mask::AllTrue(_) => raw_sizes
                    .iter()
                    .copied()
                    .fold(0usize, usize::saturating_add),
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    raw_sizes
                        .iter()
                        .enumerate()
                        .filter(|&(i, _)| vbits.value(i))
                        .fold(0usize, |acc, (_, &s)| acc.saturating_add(s))
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            };
            if total.saturating_mul(TERM_BYTES) > *budget {
                return Err(atoms::resource_limit());
            }
            let array = array
                .rebuild(ListViewRebuildMode::MakeExactWithEmptyNulls, ctx)
                .map_err(read_error)?;
            let offsets = lengths(array.offsets(), ctx)?;
            let sizes = lengths(array.sizes(), ctx)?;
            let elements = raw_terms(env, array.elements(), raw, budget, depth + 1, ctx)?;
            match &valid {
                Mask::AllTrue(_) => {
                    for index in (0..len).rev() {
                        let start = offsets[index];
                        let size = sizes[index];
                        let slice = &elements[start..start + size];
                        let list = unsafe {
                            enif_make_list_from_array(raw_env, slice.as_ptr(), slice.len() as u32)
                        };
                        *tail = unsafe { enif_make_list_cell(raw_env, list, *tail) };
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for index in (0..len).rev() {
                        let t = if vbits.value(index) {
                            let start = offsets[index];
                            let size = sizes[index];
                            let slice = &elements[start..start + size];
                            unsafe {
                                enif_make_list_from_array(
                                    raw_env,
                                    slice.as_ptr(),
                                    slice.len() as u32,
                                )
                            }
                        } else {
                            raw.nil
                        };
                        *tail = unsafe { enif_make_list_cell(raw_env, t, *tail) };
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        other => {
            // `len * TERM_BYTES` was already charged above; restore before probing.
            *budget += len * TERM_BYTES;
            prepend_probe_to_list(
                env,
                &other.into_array(),
                raw.style,
                budget,
                depth,
                ctx,
                tail,
            )
        }
    }
}

/// Encodes nested column elements into a compact `Vec<ERL_NIF_TERM>` (8 bytes/elem).
fn raw_terms(
    env: Env<'_>,
    array: &ArrayRef,
    raw: &RawAtoms,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
) -> Result<Vec<ERL_NIF_TERM>, Atom> {
    let len = array.len();
    if len == 0 {
        return Ok(Vec::new());
    }
    let minimum = terms_per_row(array.dtype())
        .saturating_mul(len)
        .saturating_mul(TERM_BYTES);
    if depth >= MAX_DEPTH || minimum > *budget {
        return Err(atoms::resource_limit());
    }
    let mut out = Vec::with_capacity(len);
    append_raw_terms(env, array, raw, budget, depth, ctx, &mut out)?;
    Ok(out)
}

fn append_raw_terms(
    env: Env<'_>,
    array: &ArrayRef,
    raw: &RawAtoms,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
    out: &mut Vec<ERL_NIF_TERM>,
) -> Result<(), Atom> {
    let len = array.len();
    if len == 0 {
        return Ok(());
    }
    if depth >= MAX_DEPTH {
        return Err(atoms::resource_limit());
    }
    if let Some(chunked) = array.as_opt::<Chunked>() {
        for chunk in ChunkedArraySlotsExt::chunks(chunked).iter() {
            append_raw_terms(env, chunk, raw, budget, depth, ctx, out)?;
        }
        return Ok(());
    }
    if !is_fast_dtype(array.dtype()) {
        return append_probe_terms(env, array, raw.style, budget, depth, ctx, out);
    }

    charge(budget, len * TERM_BYTES)?;
    let raw_env = env.as_c_arg();
    let valid = array
        .validity()
        .and_then(|validity| validity.execute_mask(len, ctx))
        .map_err(read_error)?;
    if matches!(valid, Mask::AllFalse(_)) {
        out.resize(out.len() + len, raw.nil);
        return Ok(());
    }

    match array
        .clone()
        .execute::<Canonical>(ctx)
        .map_err(read_error)?
    {
        Canonical::Bool(array) => {
            let bits = array.to_bit_buffer();
            match &valid {
                Mask::AllTrue(_) => {
                    out.extend(bits.iter().map(|b| if b { raw.true_ } else { raw.false_ }));
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    out.extend(bits.iter().zip(vbits.iter()).map(|(b, v)| {
                        if v {
                            if b { raw.true_ } else { raw.false_ }
                        } else {
                            raw.nil
                        }
                    }));
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        Canonical::Primitive(array) => match_each_native_ptype!(array.ptype(), |T| {
            let slice = array.as_slice::<T>();
            match &valid {
                Mask::AllTrue(_) => {
                    out.extend(slice.iter().map(|&v| v.to_raw_term(raw_env, raw)));
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    out.extend(slice.iter().zip(vbits.iter()).map(|(&val, v)| {
                        if v {
                            val.to_raw_term(raw_env, raw)
                        } else {
                            raw.nil
                        }
                    }));
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }),
        Canonical::Decimal(array) => match_each_decimal_value_type!(array.values_type(), |D| {
            let unscaled = Unscaled::<D>::new(env, &array, raw)?;
            let values = array.buffer::<D>();
            append_each(&values, &valid, raw.nil, out, |v| unscaled.term(v))
        }),
        Canonical::VarBinView(array) => strings_into_vec(env, &array, &valid, raw, budget, out),
        Canonical::Extension(array) if convert::is_uuid(array.ext_dtype()) => {
            let storage = array
                .storage_array()
                .clone()
                .execute::<Canonical>(ctx)
                .map_err(read_error)?;
            let Canonical::FixedSizeList(storage) = storage else {
                return Err(atoms::internal());
            };
            let bytes = storage
                .elements()
                .clone()
                .execute::<PrimitiveArray>(ctx)
                .map_err(read_error)?;
            let chunks = bytes
                .as_slice::<u8>()
                .chunks_exact(storage.list_size() as usize);
            match &valid {
                Mask::AllTrue(_) => {
                    out.extend(chunks.map(|uuid| raw.style.uuid(env, uuid).as_c_arg()));
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    out.extend(chunks.zip(vbits.iter()).map(|(uuid, v)| {
                        if v {
                            raw.style.uuid(env, uuid).as_c_arg()
                        } else {
                            raw.nil
                        }
                    }));
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        Canonical::Extension(array) => {
            let temporal = match raw.structs {
                Some(templates) => Temporal::new(env, templates, array.ext_dtype(), len)?,
                None => None,
            };
            let storage = array.storage_array();
            let Some(mut temporal) = temporal else {
                return append_raw_terms(env, storage, raw, budget, depth + 1, ctx, out);
            };
            let counts = stored_integers(storage, budget, depth + 1, ctx)?;
            if counts.ptype() == PType::I32 {
                append_each(counts.as_slice::<i32>(), &valid, raw.nil, out, |v| {
                    temporal.term(v.into())
                })
            } else {
                append_each(counts.as_slice::<i64>(), &valid, raw.nil, out, |v| {
                    temporal.term(v)
                })
            }
        }
        Canonical::Struct(array) => {
            let ncols = array.names().len();
            let mut keys = Vec::with_capacity(ncols);
            let mut columns = Vec::with_capacity(ncols);
            for (name, field) in array.names().iter().zip(array.iter_unmasked_fields()) {
                keys.push(raw.style.key(env, name.as_ref()).as_c_arg());
                columns.push(raw_terms(env, field, raw, budget, depth + 1, ctx)?);
            }
            let mut row_vals = vec![raw.nil; ncols];
            match &valid {
                Mask::AllTrue(_) => {
                    for index in 0..len {
                        for (cell, col) in row_vals.iter_mut().zip(&columns) {
                            *cell = col[index];
                        }
                        let mut map: ERL_NIF_TERM = 0;
                        if unsafe {
                            enif_make_map_from_arrays(
                                raw_env,
                                keys.as_ptr(),
                                row_vals.as_ptr(),
                                ncols,
                                &mut map,
                            )
                        } == 0
                        {
                            return Err(atoms::internal());
                        }
                        out.push(map);
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for (index, is_valid) in vbits.iter().enumerate() {
                        if !is_valid {
                            out.push(raw.nil);
                            continue;
                        }
                        for (cell, col) in row_vals.iter_mut().zip(&columns) {
                            *cell = col[index];
                        }
                        let mut map: ERL_NIF_TERM = 0;
                        if unsafe {
                            enif_make_map_from_arrays(
                                raw_env,
                                keys.as_ptr(),
                                row_vals.as_ptr(),
                                ncols,
                                &mut map,
                            )
                        } == 0
                        {
                            return Err(atoms::internal());
                        }
                        out.push(map);
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        Canonical::FixedSizeList(array) => {
            let size = array.list_size() as usize;
            let elements = raw_terms(env, array.elements(), raw, budget, depth + 1, ctx)?;
            match &valid {
                Mask::AllTrue(_) => {
                    for index in 0..len {
                        let slice = &elements[index * size..(index + 1) * size];
                        let list = unsafe {
                            enif_make_list_from_array(raw_env, slice.as_ptr(), slice.len() as u32)
                        };
                        out.push(list);
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for (index, is_valid) in vbits.iter().enumerate() {
                        if !is_valid {
                            out.push(raw.nil);
                            continue;
                        }
                        let slice = &elements[index * size..(index + 1) * size];
                        let list = unsafe {
                            enif_make_list_from_array(raw_env, slice.as_ptr(), slice.len() as u32)
                        };
                        out.push(list);
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        Canonical::List(array) => {
            let raw_sizes = lengths(array.sizes(), ctx)?;
            let total: usize = match &valid {
                Mask::AllTrue(_) => raw_sizes
                    .iter()
                    .copied()
                    .fold(0usize, usize::saturating_add),
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    raw_sizes
                        .iter()
                        .enumerate()
                        .filter(|&(i, _)| vbits.value(i))
                        .fold(0usize, |acc, (_, &s)| acc.saturating_add(s))
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            };
            if total.saturating_mul(TERM_BYTES) > *budget {
                return Err(atoms::resource_limit());
            }
            let array = array
                .rebuild(ListViewRebuildMode::MakeExactWithEmptyNulls, ctx)
                .map_err(read_error)?;
            let offsets = lengths(array.offsets(), ctx)?;
            let sizes = lengths(array.sizes(), ctx)?;
            let elements = raw_terms(env, array.elements(), raw, budget, depth + 1, ctx)?;
            match &valid {
                Mask::AllTrue(_) => {
                    for index in 0..len {
                        let start = offsets[index];
                        let size = sizes[index];
                        let slice = &elements[start..start + size];
                        let list = unsafe {
                            enif_make_list_from_array(raw_env, slice.as_ptr(), slice.len() as u32)
                        };
                        out.push(list);
                    }
                }
                Mask::Values(values) => {
                    let vbits = values.bit_buffer();
                    for (index, is_valid) in vbits.iter().enumerate() {
                        if !is_valid {
                            out.push(raw.nil);
                            continue;
                        }
                        let start = offsets[index];
                        let size = sizes[index];
                        let slice = &elements[start..start + size];
                        let list = unsafe {
                            enif_make_list_from_array(raw_env, slice.as_ptr(), slice.len() as u32)
                        };
                        out.push(list);
                    }
                }
                Mask::AllFalse(_) => unreachable!("handled above"),
            }
            Ok(())
        }
        other => {
            *budget += len * TERM_BYTES;
            append_probe_terms(env, &other.into_array(), raw.style, budget, depth, ctx, out)
        }
    }
}

/// Decodes list offsets or sizes, which are integers of any width.
#[allow(clippy::unnecessary_fallible_conversions)] // Infallible for some widths only.
fn lengths(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<Vec<usize>, Atom> {
    let array = array
        .clone()
        .execute::<PrimitiveArray>(ctx)
        .map_err(read_error)?;
    match_each_integer_ptype!(array.ptype(), |T| {
        array
            .as_slice::<T>()
            .iter()
            .map(|value| usize::try_from(*value).map_err(|_| atoms::invalid_format()))
            .collect()
    })
}

fn prepend_probe_to_list(
    env: Env<'_>,
    array: &ArrayRef,
    style: &Style,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
    tail: &mut ERL_NIF_TERM,
) -> Result<(), Atom> {
    let raw_env = env.as_c_arg();
    let mut probe = array.repeated_probe();
    for index in (0..array.len()).rev() {
        let scalar = probe.execute_scalar(index, ctx).map_err(read_error)?;
        let term = convert::scalar_output(env, &scalar, budget, depth, style)?;
        *tail = unsafe { enif_make_list_cell(raw_env, term.as_c_arg(), *tail) };
    }
    Ok(())
}

fn append_probe_terms(
    env: Env<'_>,
    array: &ArrayRef,
    style: &Style,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
    out: &mut Vec<ERL_NIF_TERM>,
) -> Result<(), Atom> {
    let mut probe = array.repeated_probe();
    for index in 0..array.len() {
        let scalar = probe.execute_scalar(index, ctx).map_err(read_error)?;
        let term = convert::scalar_output(env, &scalar, budget, depth, style)?;
        out.push(term.as_c_arg());
    }
    Ok(())
}

/// Encodes every element through scalars directly into a BEAM list, supporting every type
/// and charging exactly.
pub fn probe_list<'a>(
    env: Env<'a>,
    array: &ArrayRef,
    style: &Style,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
) -> Result<Term<'a>, Atom> {
    let mut tail = Term::list_new_empty(env).as_c_arg();
    prepend_probe_to_list(env, array, style, budget, depth, ctx, &mut tail)?;
    Ok(unsafe { Term::new(env, tail) })
}
