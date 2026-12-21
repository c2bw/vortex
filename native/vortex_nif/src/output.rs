//! Converts arrays to BEAM terms one column at a time.

use rustler::{Atom, Binary, Encoder, Env, NewBinary, Term};
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex::array::arrays::listview::{ListViewArraySlotsExt, ListViewRebuildMode};
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::varbinview::BinaryView;
use vortex::array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex::array::buffer::BufferHandle;
use vortex::array::{
    ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_integer_ptype, match_each_native_ptype,
};
use vortex::buffer::ByteBuffer;
use vortex::dtype::DType;
use vortex::mask::Mask;
use vortex::temporal::datetime::AnyTemporal;

use crate::convert::{self, MAX_DEPTH, Number};
use crate::local::read_error;
use crate::{atoms, engine};

/// What `convert::scalar_output` charges for one value.
const TERM_BYTES: usize = 32;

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

/// Bytes written into one binary before the strings are cut from it.
///
/// Allocating each string costs several times more than cutting it from a block. The BEAM copies
/// strings of up to 64 bytes out of the block, but longer ones keep it alive, so it stays small:
/// a caller that keeps one string retains at most this much.
const STRING_BLOCK_BYTES: usize = 1024;

/// Encodes strings and binaries. Repeated values share one term.
fn strings<'a>(
    env: Env<'a>,
    array: &VarBinViewArray,
    valid: &Mask,
    budget: &mut usize,
) -> Result<Vec<Term<'a>>, Atom> {
    let views = array.views();
    let buffers: Vec<ByteBuffer> = array
        .data_buffers()
        .iter()
        .map(BufferHandle::to_host_sync)
        .collect();
    let bytes = |row: usize| {
        let view = &views[row];
        if view.is_inlined() {
            view.as_inlined().value()
        } else {
            let view = view.as_view();
            &buffers[view.buffer_index as usize].as_slice()[view.as_range()]
        }
    };

    let mut recent = RecentStrings::new();
    let mut distinct = Vec::new();
    let mut repeated = Vec::new();
    for (row, view) in views.iter().enumerate() {
        if !valid.value(row) {
            continue;
        }
        charge(budget, view.len() as usize)?;
        match recent.find_or_insert(view, row) {
            Some(earlier) => repeated.push((row, earlier)),
            None => distinct.push(row),
        }
    }

    let mut terms = vec![atoms::nil().encode(env); views.len()];
    let mut rest = distinct.as_slice();
    while let Some(&first) = rest.first() {
        let mut size = bytes(first).len();
        let mut count = 1;
        for &row in &rest[1..] {
            let len = bytes(row).len();
            if size + len > STRING_BLOCK_BYTES {
                break;
            }
            size += len;
            count += 1;
        }
        let (rows, later) = rest.split_at(count);
        rest = later;

        let mut block = NewBinary::new(env, size);
        let mut unwritten = block.as_mut_slice();
        for &row in rows {
            let (target, after) = unwritten.split_at_mut(bytes(row).len());
            target.copy_from_slice(bytes(row));
            unwritten = after;
        }
        let block: Binary = block.into();
        if count == 1 {
            terms[first] = block.to_term(env);
            continue;
        }
        let mut start = 0;
        for &row in rows {
            let len = bytes(row).len();
            let string = block
                .make_subbinary(start, len)
                .map_err(|_| atoms::internal())?;
            terms[row] = string.to_term(env);
            start += len;
        }
    }
    // The earlier row is the first of its kind, so it already has its term.
    for (row, earlier) in repeated {
        terms[row] = terms[earlier];
    }
    Ok(terms)
}

/// Finds the first row that held an equal string, as long as few other strings came between.
///
/// Equal views name the same bytes: short strings are stored in the view itself, and longer ones
/// by their place in a buffer.
struct RecentStrings(Vec<Option<(u128, usize)>>);

impl RecentStrings {
    const BITS: u32 = 10;

    fn new() -> Self {
        Self(vec![None; 1 << Self::BITS])
    }

    /// Returns the earlier row with the same view if it is still known, or records `row`.
    fn find_or_insert(&mut self, view: &BinaryView, row: usize) -> Option<usize> {
        let key = view.as_u128();
        // Multiplying by an odd constant spreads nearby offsets over the high bits.
        let hash = ((key ^ (key >> 64)) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let entry = &mut self.0[(hash >> (u64::BITS - Self::BITS)) as usize];
        match entry {
            Some((known, earlier)) if *known == key => Some(*earlier),
            _ => {
                *entry = Some((key, row));
                None
            }
        }
    }
}

/// Encodes every element, charging `budget` at least as much as `probe` does.
pub fn terms<'a>(
    env: Env<'a>,
    array: ArrayRef,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
) -> Result<Vec<Term<'a>>, Atom> {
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
    match array.dtype() {
        DType::Bool(_)
        | DType::Primitive(..)
        | DType::Utf8(_)
        | DType::Binary(_)
        | DType::List(..)
        | DType::FixedSizeList(..)
        | DType::Struct(..) => {}
        DType::Extension(ext)
            if ext.metadata_opt::<AnyTemporal>().is_some() || convert::is_uuid(ext) => {}
        _ => return probe(env, &array, budget, depth, ctx),
    }

    charge(budget, len * TERM_BYTES)?;
    let valid = array
        .validity()
        .and_then(|validity| validity.execute_mask(len, ctx))
        .map_err(read_error)?;
    let nil = atoms::nil().encode(env);
    let or_nil = |index: usize, value: Term<'a>| if valid.value(index) { value } else { nil };

    Ok(match array.execute::<Canonical>(ctx).map_err(read_error)? {
        Canonical::Bool(array) => {
            let (yes, no) = (true.encode(env), false.encode(env));
            array
                .to_bit_buffer()
                .iter()
                .enumerate()
                .map(|(index, value)| or_nil(index, if value { yes } else { no }))
                .collect()
        }
        Canonical::Primitive(array) => match_each_native_ptype!(array.ptype(), |T| {
            array
                .as_slice::<T>()
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    if valid.value(index) {
                        value.to_term(env)
                    } else {
                        nil
                    }
                })
                .collect()
        }),
        Canonical::VarBinView(array) => strings(env, &array, &valid, budget)?,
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
            bytes
                .as_slice::<u8>()
                .chunks_exact(storage.list_size() as usize)
                .enumerate()
                .map(|(index, uuid)| {
                    if valid.value(index) {
                        convert::binary(env, uuid)
                    } else {
                        nil
                    }
                })
                .collect()
        }
        Canonical::Extension(array) => {
            terms(env, array.storage_array().clone(), budget, depth + 1, ctx)?
        }
        Canonical::Struct(array) => {
            let mut keys = Vec::new();
            let mut columns = Vec::new();
            for (name, field) in array.names().iter().zip(array.iter_unmasked_fields()) {
                keys.push(name.as_ref().encode(env));
                columns.push(terms(env, field.clone(), budget, depth + 1, ctx)?);
            }
            let mut row = vec![nil; keys.len()];
            (0..len)
                .map(|index| {
                    if !valid.value(index) {
                        return Ok(nil);
                    }
                    for (cell, column) in row.iter_mut().zip(&columns) {
                        *cell = column[index];
                    }
                    Term::map_from_term_arrays(env, &keys, &row).map_err(|_| atoms::internal())
                })
                .collect::<Result<_, Atom>>()?
        }
        Canonical::FixedSizeList(array) => {
            let size = array.list_size() as usize;
            let elements = terms(env, array.elements().clone(), budget, depth + 1, ctx)?;
            (0..len)
                .map(|index| {
                    or_nil(
                        index,
                        elements[index * size..(index + 1) * size].encode(env),
                    )
                })
                .collect()
        }
        Canonical::List(array) => {
            // Lists may share elements, so bound their total before copying them apart.
            let total = lengths(array.sizes(), ctx)?
                .into_iter()
                .enumerate()
                .filter(|&(index, _)| valid.value(index))
                .fold(0, |total: usize, (_, size)| total.saturating_add(size));
            if total.saturating_mul(TERM_BYTES) > *budget {
                return Err(atoms::resource_limit());
            }
            let array = array
                .rebuild(ListViewRebuildMode::MakeExactWithEmptyNulls, ctx)
                .map_err(read_error)?;
            let offsets = lengths(array.offsets(), ctx)?;
            let sizes = lengths(array.sizes(), ctx)?;
            let elements = terms(env, array.elements().clone(), budget, depth + 1, ctx)?;
            offsets
                .into_iter()
                .zip(sizes)
                .enumerate()
                .map(|(index, (start, size))| {
                    if valid.value(index) {
                        elements[start..start + size].encode(env)
                    } else {
                        nil
                    }
                })
                .collect()
        }
        other => return probe(env, &other.into_array(), budget, depth, ctx),
    })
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

/// Encodes every element through scalars, which supports every type and charges exactly.
pub fn probe<'a>(
    env: Env<'a>,
    array: &ArrayRef,
    budget: &mut usize,
    depth: usize,
    ctx: &mut ExecutionCtx,
) -> Result<Vec<Term<'a>>, Atom> {
    let mut probe = array.repeated_probe();
    (0..array.len())
        .map(|index| {
            let scalar = probe.execute_scalar(index, ctx).map_err(read_error)?;
            convert::scalar_output(env, &scalar, budget, depth)
        })
        .collect()
}
