//! Fixed-width columns as raw binaries.

use crate::request::guarded;
use rustler::{Atom, Binary, Encoder, Env, NewBinary, ResourceArc, Term};
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::chunked::ChunkedArraySlotsExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex::array::arrays::varbinview::BinaryView;
use vortex::array::arrays::{
    BoolArray, Chunked, ExtensionArray, FixedSizeListArray, PrimitiveArray, VarBinViewArray,
};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::buffer::{Alignment, BitBuffer, BufferMut, ByteBuffer, ByteBufferMut};
use vortex::dtype::{DType, Nullability};
use vortex::error::VortexResult;
use vortex::mask::Mask;
use vortex::temporal::datetime::AnyTemporal;

use crate::local::read_error;
use crate::{Array, atoms, convert, request};

/// Bytes per element and elements per row of a supported dtype. Booleans take one byte.
fn layout(dtype: &DType) -> Option<(usize, usize)> {
    match dtype {
        DType::Bool(_) => Some((1, 1)),
        DType::Primitive(ptype, _) => Some((ptype.byte_width(), 1)),
        DType::Extension(ext) if ext.metadata_opt::<AnyTemporal>().is_some() => {
            layout(ext.storage_dtype())
        }
        DType::FixedSizeList(child, size, _) => match child.as_ref() {
            DType::FixedSizeList(..) => None,
            child => Some((layout(child)?.0, *size as usize)),
        },
        _ => None,
    }
}

#[inline]
fn ensure_validity<'a, 'b>(
    env: Env<'a>,
    validity: &'b mut Option<NewBinary<'a>>,
    elements: usize,
) -> &'b mut [u8] {
    validity
        .get_or_insert_with(|| {
            let mut bin = NewBinary::new(env, elements);
            bin.as_mut_slice().fill(1);
            bin
        })
        .as_mut_slice()
}

#[inline]
fn fill_one(dst: &mut [u8], fill: Option<&[u8]>) {
    match fill {
        Some(fill) => dst.copy_from_slice(fill),
        None => dst.fill(0),
    }
}

#[inline]
fn fill_bytes(dst: &mut [u8], width: usize, fill: Option<&[u8]>) {
    match fill {
        Some(fill) => {
            for slot in dst.chunks_exact_mut(width) {
                slot.copy_from_slice(fill);
            }
        }
        None => dst.fill(0),
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_mask<'a>(
    env: Env<'a>,
    mask: &Mask,
    row_offset: usize,
    chunk_rows: usize,
    position: usize,
    stride: usize,
    width: usize,
    elements: usize,
    fill: Option<&[u8]>,
    data: &mut [u8],
    validity: &mut Option<NewBinary<'a>>,
) {
    match mask {
        Mask::AllTrue(_) => {}
        Mask::AllFalse(_) => {
            let v_slice = ensure_validity(env, validity, elements);
            if stride == 1 {
                v_slice[row_offset..row_offset + chunk_rows].fill(0);
                fill_bytes(
                    &mut data[row_offset * width..(row_offset + chunk_rows) * width],
                    width,
                    fill,
                );
            } else {
                for r in 0..chunk_rows {
                    let idx = (row_offset + r) * stride + position;
                    v_slice[idx] = 0;
                    fill_one(&mut data[idx * width..(idx + 1) * width], fill);
                }
            }
        }
        Mask::Values(values) => {
            let v_slice = ensure_validity(env, validity, elements);
            let bits = values.bit_buffer();
            if stride == 1 {
                for (r, is_valid) in bits.iter().enumerate() {
                    if !is_valid {
                        let idx = row_offset + r;
                        v_slice[idx] = 0;
                        fill_one(&mut data[idx * width..(idx + 1) * width], fill);
                    }
                }
            } else {
                for (r, is_valid) in bits.iter().enumerate() {
                    if !is_valid {
                        let idx = (row_offset + r) * stride + position;
                        v_slice[idx] = 0;
                        fill_one(&mut data[idx * width..(idx + 1) * width], fill);
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn transpose_primitive(
    src: &[u8],
    data: &mut [u8],
    row_offset: usize,
    position: usize,
    stride: usize,
    width: usize,
) {
    match width {
        1 => {
            for (r, &v) in src.iter().enumerate() {
                data[(row_offset + r) * stride + position] = v;
            }
        }
        2 => {
            let (src_chunks, _) = src.as_chunks::<2>();
            let (dst_chunks, _) = data.as_chunks_mut::<2>();
            for (r, &v) in src_chunks.iter().enumerate() {
                dst_chunks[(row_offset + r) * stride + position] = v;
            }
        }
        4 => {
            let (src_chunks, _) = src.as_chunks::<4>();
            let (dst_chunks, _) = data.as_chunks_mut::<4>();
            for (r, &v) in src_chunks.iter().enumerate() {
                dst_chunks[(row_offset + r) * stride + position] = v;
            }
        }
        8 => {
            let (src_chunks, _) = src.as_chunks::<8>();
            let (dst_chunks, _) = data.as_chunks_mut::<8>();
            for (r, &v) in src_chunks.iter().enumerate() {
                dst_chunks[(row_offset + r) * stride + position] = v;
            }
        }
        _ => {
            for (r, value) in src.chunks_exact(width).enumerate() {
                let start = ((row_offset + r) * stride + position) * width;
                data[start..start + width].copy_from_slice(value);
            }
        }
    }
}

/// Streams a column (including `ChunkedArray` chunks and `Bool`) directly into the output
/// `NewBinary` buffers without allocating an intermediate full-column `ByteBuffer`.
#[allow(clippy::too_many_arguments)]
fn write_column<'a>(
    env: Env<'a>,
    array: &ArrayRef,
    position: usize,
    stride: usize,
    width: usize,
    per_row: usize,
    elements: usize,
    fill: Option<&[u8]>,
    data: &mut [u8],
    validity: &mut Option<NewBinary<'a>>,
    row_offset: &mut usize,
    ctx: &mut ExecutionCtx,
) -> Result<(), Atom> {
    if array.is_empty() {
        return Ok(());
    }
    if let Some(chunked) = array.as_opt::<Chunked>() {
        for chunk in ChunkedArraySlotsExt::chunks(chunked).iter() {
            write_column(
                env, chunk, position, stride, width, per_row, elements, fill, data, validity,
                row_offset, ctx,
            )?;
        }
        return Ok(());
    }

    let chunk_rows = array.len();
    match array
        .clone()
        .execute::<Canonical>(ctx)
        .map_err(read_error)?
    {
        Canonical::Bool(bool_arr) => {
            let valid = array
                .validity()
                .and_then(|v| v.execute_mask(chunk_rows, ctx))
                .map_err(read_error)?;
            let bits = bool_arr.to_bit_buffer();
            let base = *row_offset;
            if stride == 1 {
                let dst = &mut data[base..base + chunk_rows];
                for (d, b) in dst.iter_mut().zip(bits.iter()) {
                    *d = u8::from(b);
                }
            } else {
                for (r, b) in bits.iter().enumerate() {
                    data[(base + r) * stride + position] = u8::from(b);
                }
            }
            apply_mask(
                env, &valid, base, chunk_rows, position, stride, width, elements, fill, data,
                validity,
            );
            *row_offset += chunk_rows;
            Ok(())
        }
        Canonical::Primitive(prim_arr) => {
            let valid = array
                .validity()
                .and_then(|v| v.execute_mask(chunk_rows, ctx))
                .map_err(read_error)?;
            let host = prim_arr.into_data_parts().buffer.to_host_sync();
            let src = host.as_slice();
            if src.len() != chunk_rows * width {
                return Err(atoms::internal());
            }
            let base = *row_offset;
            if stride == 1 {
                let start = base * width;
                data[start..start + src.len()].copy_from_slice(src);
            } else {
                transpose_primitive(src, data, base, position, stride, width);
            }
            apply_mask(
                env, &valid, base, chunk_rows, position, stride, width, elements, fill, data,
                validity,
            );
            *row_offset += chunk_rows;
            Ok(())
        }
        Canonical::Extension(ext) => write_column(
            env,
            ext.storage_array(),
            position,
            stride,
            width,
            per_row,
            elements,
            fill,
            data,
            validity,
            row_offset,
            ctx,
        ),
        Canonical::FixedSizeList(fsl) => {
            let valid = array
                .validity()
                .and_then(|v| v.execute_mask(chunk_rows, ctx))
                .map_err(read_error)?;
            let size = fsl.list_size() as usize;
            if size != per_row || stride != 1 {
                return Err(atoms::internal());
            }
            let base = *row_offset;
            let mut elem_offset = base * size;
            write_column(
                env,
                fsl.elements(),
                0,
                1,
                width,
                1,
                elements,
                fill,
                data,
                validity,
                &mut elem_offset,
                ctx,
            )?;
            if elem_offset != (base + chunk_rows) * size {
                return Err(atoms::internal());
            }
            // Apply outer FixedSizeList nulls row-by-row (no `index / size` division).
            match &valid {
                Mask::AllTrue(_) => {}
                Mask::AllFalse(_) => {
                    let v_slice = ensure_validity(env, validity, elements);
                    let start = base * size;
                    let count = chunk_rows * size;
                    v_slice[start..start + count].fill(0);
                    fill_bytes(
                        &mut data[start * width..(start + count) * width],
                        width,
                        fill,
                    );
                }
                Mask::Values(values) => {
                    let v_slice = ensure_validity(env, validity, elements);
                    let elem_base = base * size;
                    for (row, is_valid) in values.bit_buffer().iter().enumerate() {
                        if !is_valid {
                            let start = elem_base + row * size;
                            v_slice[start..start + size].fill(0);
                            fill_bytes(
                                &mut data[start * width..(start + size) * width],
                                width,
                                fill,
                            );
                        }
                    }
                }
            }
            *row_offset += chunk_rows;
            Ok(())
        }
        _ => Err(atoms::unsupported_type()),
    }
}

/// Copies fixed-width columns of one dtype into one binary, row by row, together with a byte
/// per element that is 1 for a value and 0 for a null, or nil if there are no nulls. `fill`
/// holds the bytes that stand in for a null.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_buffer<'a>(
    env: Env<'a>,
    arrays: Vec<ResourceArc<Array>>,
    fill: Option<Binary<'a>>,
    limits: (usize, usize),
) -> Term<'a> {
    guarded(env, || {
        export(env, &arrays, fill.as_ref().map(Binary::as_slice), limits)
    })
}

type Exported<'a> = (Term<'a>, Option<Term<'a>>);

fn export<'a>(
    env: Env<'a>,
    arrays: &[ResourceArc<Array>],
    fill: Option<&[u8]>,
    limits: (usize, usize),
) -> Result<Exported<'a>, Atom> {
    let first = &arrays.first().ok_or_else(atoms::schema_mismatch)?.0;
    let rows = first.len();
    let (width, per_row) = layout(first.dtype()).ok_or_else(atoms::unsupported_type)?;
    if arrays
        .iter()
        .any(|array| array.0.len() != rows || !array.0.dtype().eq_ignore_nullability(first.dtype()))
        || fill.is_some_and(|fill| fill.len() != width)
    {
        return Err(atoms::schema_mismatch());
    }
    if arrays.len() > 1 && per_row != 1 {
        return Err(atoms::unsupported_type());
    }
    let elements = rows
        .checked_mul(per_row)
        .and_then(|elements| elements.checked_mul(arrays.len()))
        .ok_or_else(atoms::resource_limit)?;
    let size = elements
        .checked_mul(width)
        .ok_or_else(atoms::resource_limit)?;
    if rows > limits.0 || size > limits.1 {
        return Err(atoms::resource_limit());
    }

    let mut ctx = request::executor()?.session.create_execution_ctx();
    let mut data = NewBinary::new(env, size);
    let mut validity: Option<NewBinary<'a>> = None;
    let stride = arrays.len();
    let target = data.as_mut_slice();
    for (position, array) in arrays.iter().enumerate() {
        let mut row_offset = 0usize;
        write_column(
            env,
            &array.0,
            position,
            stride,
            width,
            per_row,
            elements,
            fill,
            target,
            &mut validity,
            &mut row_offset,
            &mut ctx,
        )?;
        if row_offset != rows {
            return Err(atoms::internal());
        }
    }
    Ok((data.into(), validity.map(Into::into)))
}

/// Builds a fixed-width column from native-endian values and an optional byte per element that
/// is 0 for a null.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_from_buffer<'a>(
    env: Env<'a>,
    data: Binary<'a>,
    validity: Option<Binary<'a>>,
    dtype: Term<'a>,
) -> Term<'a> {
    convert::dtype(dtype)
        .and_then(|dtype| import(&data, validity.as_ref().map(Binary::as_slice), &dtype))
        .map(|array| ResourceArc::new(Array::new(array)))
        .encode(env)
}

/// Builds a column of text or bytes from its values one after the other, and where each begins
/// and the last one ends, as native 32-bit integers. This is the layout of Arrow.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_from_text<'a>(
    env: Env<'a>,
    data: Binary<'a>,
    offsets: Binary<'a>,
    validity: Option<Binary<'a>>,
    dtype: Term<'a>,
) -> Term<'a> {
    guarded(env, || {
        let dtype = convert::dtype(dtype)?;
        text(
            &data,
            &offsets,
            validity.as_ref().map(Binary::as_slice),
            dtype,
        )
        .map(|array| ResourceArc::new(Array::new(array)))
    })
}

fn text(
    data: &[u8],
    offsets: &[u8],
    validity: Option<&[u8]>,
    dtype: DType,
) -> Result<ArrayRef, Atom> {
    if !matches!(dtype, DType::Utf8(_) | DType::Binary(_)) {
        return Err(atoms::unsupported_type());
    }
    if data.len() > convert::MAX_INPUT_BYTES || offsets.len() > convert::MAX_INPUT_BYTES {
        return Err(atoms::resource_limit());
    }
    let (offsets, rest) = offsets.as_chunks::<4>();
    let rows = offsets.len().saturating_sub(1);
    if offsets.is_empty()
        || !rest.is_empty()
        || validity.is_some_and(|validity| {
            validity.len() != rows || (!dtype.is_nullable() && validity.contains(&0))
        })
    {
        return Err(atoms::schema_mismatch());
    }
    let at = |index: usize| u32::from_ne_bytes(offsets[index]) as usize;
    let used = data
        .get(at(0)..at(rows))
        .ok_or_else(atoms::schema_mismatch)?;
    let utf8 = match dtype {
        DType::Utf8(_) => Some(std::str::from_utf8(used).map_err(|_| atoms::schema_mismatch())?),
        _ => None,
    };
    let mut views = BufferMut::<BinaryView>::with_capacity(rows);
    let mut inlined = true;
    let mut start = 0;
    for row in 0..rows {
        // Within `used`, which may start later than `data`.
        let end = at(row + 1)
            .checked_sub(at(0))
            .ok_or_else(atoms::schema_mismatch)?;
        let value = used.get(start..end).ok_or_else(atoms::schema_mismatch)?;
        if utf8.is_some_and(|text| !text.is_char_boundary(end)) {
            return Err(atoms::schema_mismatch());
        }
        views.push(if validity.is_some_and(|validity| validity[row] == 0) {
            BinaryView::default()
        } else {
            inlined &= value.len() <= BinaryView::MAX_INLINED_SIZE;
            BinaryView::make_view(value, 0, start as u32)
        });
        start = end;
    }
    let buffers = if inlined {
        Vec::new()
    } else {
        vec![ByteBuffer::copy_from(used)]
    };
    let valid = validity.map_or_else(
        || Mask::new_true(rows),
        |validity| Mask::from_iter(validity.iter().map(|byte| *byte != 0)),
    );
    let validity = Validity::from_mask(valid, dtype.nullability());
    // SAFETY: Each view is of a range of the only buffer or inlined. The text is UTF-8, and all
    // ranges begin and end between characters.
    Ok(
        unsafe { VarBinViewArray::new_unchecked(views.freeze(), buffers.into(), dtype, validity) }
            .into_array(),
    )
}

fn import(data: &[u8], validity: Option<&[u8]>, dtype: &DType) -> Result<ArrayRef, Atom> {
    let (width, per_row) = layout(dtype).ok_or_else(atoms::unsupported_type)?;
    if data.len() > convert::MAX_INPUT_BYTES {
        return Err(atoms::resource_limit());
    }
    let elements = data.len() / width;
    if !data.len().is_multiple_of(width * per_row)
        || validity.is_some_and(|validity| validity.len() != elements)
    {
        return Err(atoms::schema_mismatch());
    }
    let valid = validity.map_or_else(
        || Mask::new_true(elements),
        |validity| Mask::from_iter(validity.iter().map(|byte| *byte != 0)),
    );
    build(data, valid, dtype).map_err(|_| atoms::schema_mismatch())
}

fn build(data: &[u8], valid: Mask, dtype: &DType) -> VortexResult<ArrayRef> {
    let nullability = dtype.nullability();
    if let DType::FixedSizeList(child, size, _) = dtype {
        let rows = valid.len() / *size as usize;
        let elements = build(data, valid, child)?;
        let validity = Validity::from(nullability);
        return Ok(FixedSizeListArray::try_new(elements, *size, validity, rows)?.into_array());
    }
    if nullability == Nullability::NonNullable && !valid.all_true() {
        vortex::error::vortex_bail!("nulls in a required column");
    }
    Ok(match dtype {
        DType::Bool(_) => {
            // Single-pass validation (every byte must be 0 or 1) + LSB-first bit-packing.
            let mut packed = ByteBufferMut::zeroed(data.len().div_ceil(8));
            let dst = packed.as_mut_slice();
            let (chunks, rem) = data.as_chunks::<8>();
            let mut invalid = 0u8;
            for (out_byte, chunk) in dst.iter_mut().zip(chunks) {
                let mut word = 0u8;
                for (bit, &b) in chunk.iter().enumerate() {
                    invalid |= b;
                    word |= (b & 1) << bit;
                }
                *out_byte = word;
            }
            if !rem.is_empty() {
                let mut word = 0u8;
                for (bit, &b) in rem.iter().enumerate() {
                    invalid |= b;
                    word |= (b & 1) << bit;
                }
                dst[chunks.len()] = word;
            }
            if invalid > 1 {
                vortex::error::vortex_bail!("booleans are 0 or 1");
            }
            let bits = BitBuffer::new(packed.freeze(), data.len());
            BoolArray::try_new(bits, Validity::from_mask(valid, nullability))?.into_array()
        }
        DType::Extension(ext) => {
            ExtensionArray::try_new(ext.clone(), build(data, valid, ext.storage_dtype())?)?
                .into_array()
        }
        DType::Primitive(ptype, _) => PrimitiveArray::from_byte_buffer(
            ByteBuffer::copy_from_aligned(data, Alignment::new(ptype.byte_width())),
            *ptype,
            Validity::from_mask(valid, nullability),
        )
        .into_array(),
        _ => vortex::error::vortex_bail!("not a fixed-width column"),
    })
}
